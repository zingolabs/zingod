//! Consensus bytes → [`BlockAuth`]: ZIP 244 / ZIP 229 txid digest tree nodes + `hashAuthDataRoot`
//!
//! - librustzcash exposes a transaction's txid + auth commitment, not the tree's inner nodes
//!   (`pub(crate)`): hashed here per its `txid.rs` + orchard's `commitments.rs`
//! - every node set recombined to its txid before it leaves ([`DecodeError::Digests`] = drift
//!   from librustzcash, never served)

use std::io::Write as _;

use blake2b_simd::{Params, State};
use zcash_primitives::transaction::{CompressedTransaction, TxVersion};
use zcash_protocol::consensus::BranchId;
use zcash_protocol::value::ZatBalance;
use zingod_consensus::commitments::{auth_data_root, LEGACY_AUTH_DIGEST};
use zingod_primitives::types::{
    ActionDigestNodes, BlockAuth, SaplingDigestNodes, TxAuth, TxDigestNodes,
};

use crate::DecodeError;

type OrchardBytes = orchard::BundleBytes<orchard::bundle::Authorized, ZatBalance>;
type Digest = [u8; 32];

/// One Orchard-shaped bundle's personalizations (bundle, compact, memos, noncompact)
struct ActionFormat {
    bundle: &'static [u8; 16],
    compact: &'static [u8; 16],
    memos: &'static [u8; 16],
    noncompact: &'static [u8; 16],
    anchored: bool,
}

const ORCHARD_V5: ActionFormat = ActionFormat {
    bundle: b"ZTxIdOrchardHash",
    compact: b"ZTxIdOrcActCHash",
    memos: b"ZTxIdOrcActMHash",
    noncompact: b"ZTxIdOrcActNHash",
    anchored: true,
};
const ORCHARD_V6: ActionFormat =
    ActionFormat { bundle: b"ZTxIdOrchardH_v6", anchored: false, ..ORCHARD_V5 };
const IRONWOOD_V6: ActionFormat = ActionFormat {
    bundle: b"ZTxIdIronwd_H_v6",
    compact: b"ZTxIdIrnActCH_v6",
    memos: b"ZTxIdIrnActMH_v6",
    noncompact: b"ZTxIdIrnActNH_v6",
    anchored: false,
};

fn hasher(personal: &[u8; 16]) -> State {
    Params::new().hash_length(32).personal(personal).to_state()
}

fn done(state: &State) -> Digest {
    state.finalize().as_bytes().try_into().expect("hash_length(32)")
}

/// `header` (as mined) + `transactions` (block order) → the block's [`BlockAuth`]
pub(crate) fn block_auth(
    header: &[u8],
    transactions: &[CompressedTransaction],
) -> Result<BlockAuth, DecodeError> {
    let digests = transactions.iter().map(|tx| match legacy(tx.version()) {
        true => LEGACY_AUTH_DIGEST,
        false => tx.auth_commitment().as_bytes().try_into().expect("a BLAKE2b-256 digest"),
    });
    Ok(BlockAuth {
        header: header.to_vec(),
        transactions: transactions.iter().map(tx_auth).collect::<Result<_, _>>()?,
        auth_data_root: auth_data_root(digests.collect()),
    })
}

/// Version 4 or earlier: txid over the bytes, no digest tree
fn legacy(version: TxVersion) -> bool {
    matches!(version, TxVersion::Sprout(_) | TxVersion::V3 | TxVersion::V4)
}

fn tx_auth(tx: &CompressedTransaction) -> Result<TxAuth, DecodeError> {
    let version = tx.version();
    if legacy(version) {
        return Ok(TxAuth::Legacy);
    }
    let v6 = version.has_ironwood();
    let mut header = hasher(b"ZTxIdHeadersHash");
    for field in [
        version.header(),
        version.version_group_id(),
        u32::from(tx.consensus_branch_id()),
        tx.lock_time(),
        u32::from(tx.expiry_height()),
    ] {
        header.update(&field.to_le_bytes());
    }

    let mut transparent = hasher(b"ZTxIdTranspaHash");
    let sequence = tx.transparent_bundle().map(|bundle| {
        let mut prevouts = hasher(b"ZTxIdPrevoutHash");
        let mut sequence = hasher(b"ZTxIdSequencHash");
        let mut outputs = hasher(b"ZTxIdOutputsHash");
        for input in &bundle.vin {
            input.prevout().write(&mut prevouts).expect("a hasher takes every write");
            sequence.update(&input.sequence().to_le_bytes());
        }
        for output in &bundle.vout {
            output.write(&mut outputs).expect("a hasher takes every write");
        }
        let sequence = done(&sequence);
        transparent.update(&done(&prevouts)).update(&sequence).update(&done(&outputs));
        sequence
    });

    let mut compact = Compact::default();
    let sapling = tx.sapling_bundle().map(|bundle| {
        let (spends, outputs) = (bundle.shielded_spends(), bundle.shielded_outputs());
        let mut nullifiers = hasher(b"ZTxIdSSpendCHash");
        let mut spends_noncompact =
            hasher(if v6 { b"ZTxIdSSpendNH_v6" } else { b"ZTxIdSSpendNHash" });
        for spend in spends {
            // cv ‖ anchor ‖ nf ‖ rk ‖ zkproof ‖ sig (v6: the anchor moves to the auth digest)
            let bytes = spend.to_bytes();
            nullifiers.update(&bytes[64..96]);
            spends_noncompact.update(&bytes[..32]);
            if !v6 {
                spends_noncompact.update(&bytes[32..64]);
            }
            spends_noncompact.update(&bytes[96..128]);
        }
        let mut outputs_compact = hasher(b"ZTxIdSOutC__Hash");
        let mut memos = hasher(b"ZTxIdSOutM__Hash");
        let mut outputs_noncompact = hasher(b"ZTxIdSOutN__Hash");
        for output in outputs {
            let enc = output.enc_ciphertext();
            outputs_compact.update(&output.cmu().to_bytes());
            outputs_compact.update(&output.ephemeral_key().0);
            outputs_compact.update(&enc[..52]);
            memos.update(&enc[52..564]);
            outputs_noncompact.update(&output.cv().to_bytes());
            outputs_noncompact.update(&enc[564..]);
            outputs_noncompact.update(output.out_ciphertext());
        }
        compact.sapling_spends = (!spends.is_empty()).then(|| done(&nullifiers));
        compact.sapling_outputs = (!outputs.is_empty()).then(|| done(&outputs_compact));
        SaplingDigestNodes {
            spends_noncompact: (!spends.is_empty()).then(|| done(&spends_noncompact)),
            outputs_memos: (!outputs.is_empty()).then(|| done(&memos)),
            outputs_noncompact: (!outputs.is_empty()).then(|| done(&outputs_noncompact)),
            value_balance: i64::from(*bundle.value_balance()),
        }
    });
    let orchard_format = if v6 { &ORCHARD_V6 } else { &ORCHARD_V5 };
    let orchard = tx.orchard_bundle().map(|bundle| {
        let (nodes, actions) = action_nodes(bundle, orchard_format);
        compact.orchard = Some(actions);
        nodes
    });
    let ironwood = tx.ironwood_bundle().map(|bundle| {
        let (nodes, actions) = action_nodes(bundle, &IRONWOOD_V6);
        compact.ironwood = Some(actions);
        nodes
    });

    let nodes = TxDigestNodes {
        // header word less its `fOverwintered` bit: 5 or 6
        version: version.header() & !(1 << 31),
        header: done(&header),
        transparent: done(&transparent),
        sequence,
        sapling,
        orchard,
        ironwood,
    };
    let recombined = txid(&nodes, tx.consensus_branch_id(), &compact, v6);
    match recombined == *tx.txid().as_ref() {
        true => Ok(TxAuth::Digests(Box::new(nodes))),
        false => Err(DecodeError::Digests(tx.txid())),
    }
}

/// One Orchard-shaped bundle's nodes + its compact-actions digest
fn action_nodes(bundle: &OrchardBytes, format: &ActionFormat) -> (ActionDigestNodes, Digest) {
    let mut compact = hasher(format.compact);
    let mut memos = hasher(format.memos);
    let mut noncompact = hasher(format.noncompact);
    for action in bundle.actions() {
        // cv_net ‖ nf ‖ rk ‖ cmx ‖ epk ‖ enc (580) ‖ out (80)
        let bytes = action.to_bytes();
        let enc = &bytes[160..740];
        compact.update(&bytes[32..64]).update(&bytes[96..160]).update(&enc[..52]);
        memos.update(&enc[52..564]);
        noncompact.update(&bytes[..32]).update(&bytes[64..96]).update(&enc[564..]);
        noncompact.update(&bytes[740..]);
    }
    let nodes = ActionDigestNodes {
        memos: done(&memos),
        noncompact: done(&noncompact),
        flags: bundle.flag_byte(),
        value_balance: i64::from(*bundle.value_balance()),
        anchor: format.anchored.then(|| bundle.anchor().to_bytes()),
    };
    (nodes, done(&compact))
}

/// What a compact transaction rebuilds itself (`None` = that part absent)
#[derive(Default)]
struct Compact {
    sapling_spends: Option<Digest>,
    sapling_outputs: Option<Digest>,
    orchard: Option<Digest>,
    ironwood: Option<Digest>,
}

/// `nodes` + the compact digests → the txid they commit to (ZIP 244 T, ZIP 229)
fn txid(nodes: &TxDigestNodes, branch: BranchId, compact: &Compact, v6: bool) -> Digest {
    let mut sapling = hasher(b"ZTxIdSaplingHash");
    if let Some(bundle) = &nodes.sapling {
        let mut spends = hasher(b"ZTxIdSSpendsHash");
        if let (Some(compact), Some(noncompact)) =
            (compact.sapling_spends, bundle.spends_noncompact)
        {
            spends.update(&compact).update(&noncompact);
        }
        let mut outputs = hasher(b"ZTxIdSOutputHash");
        if let (Some(compact), Some(memos), Some(noncompact)) =
            (compact.sapling_outputs, bundle.outputs_memos, bundle.outputs_noncompact)
        {
            outputs.update(&compact).update(&memos).update(&noncompact);
        }
        sapling.update(&done(&spends)).update(&done(&outputs));
        sapling.update(&bundle.value_balance.to_le_bytes());
    }
    let actions = |format: &ActionFormat, bundle: &Option<ActionDigestNodes>, compact| {
        let mut digest = hasher(format.bundle);
        if let (Some(bundle), Some(compact)) = (bundle, compact) {
            let compact: Digest = compact;
            digest.update(&compact).update(&bundle.memos).update(&bundle.noncompact);
            digest.update(&[bundle.flags]).update(&bundle.value_balance.to_le_bytes());
            if let Some(anchor) = bundle.anchor {
                digest.update(&anchor);
            }
        }
        done(&digest)
    };

    let mut personal = *b"ZcashTxHash_\0\0\0\0";
    (&mut personal[12..]).write_all(&u32::from(branch).to_le_bytes()).expect("4 bytes left");
    let mut txid = hasher(&personal);
    txid.update(&nodes.header).update(&nodes.transparent).update(&done(&sapling));
    let orchard_format = if v6 { &ORCHARD_V6 } else { &ORCHARD_V5 };
    txid.update(&actions(orchard_format, &nodes.orchard, compact.orchard));
    if v6 {
        txid.update(&actions(&IRONWOOD_V6, &nodes.ironwood, compact.ironwood));
    }
    done(&txid)
}
