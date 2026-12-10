//! [`TxBuilder`] → consensus bytes, written by librustzcash
//!
//! - values, spends, note tags = the test's ([`TxBuilder`]), every other field filled here
//! - Each bundle laid out field by field in librustzcash's byte tier (`transaction::bytes`), which
//!   writes the encoding
//! - Points, proofs, signatures = deterministic filler (the reader never decompresses them)

use orchard::Proof;
use zcash_primitives::transaction::bytes::{
    LegacyTransactionBodyBytes, LegacyTransparentBundleBytes, LegacyTransparentInputBytes,
    OrchardActionBytes, OrchardBundleBytes, SaplingBundleBytes, SaplingOutputBytes,
    SaplingOutputV4Bytes, SaplingSpendBytes, SaplingSpendV4Bytes, SproutBundleBytes,
    SproutJoinSplitBytes, SproutProofBytes, TransactionBodyBytes, TransactionBytes,
    TransparentOutputBytes, TransparentOutputValueBytes, V4SaplingBundleBytes,
    V5TransactionBodyBytes, V6TransactionBodyBytes,
};
use zcash_primitives::transaction::TxVersion;
use zcash_protocol::consensus::{BlockHeight, BranchId, NetworkUpgrade, Parameters};
use zcash_protocol::local_consensus::LocalNetwork;
use zcash_protocol::value::{ZatBalance, Zatoshis};
use zcash_script::script::Code;
use zcash_transparent::address::Script;
use zcash_transparent::bundle::OutPoint;
use zingod_primitives::sha256d;
use zingod_primitives::types::{NoteCommitment, Nullifier, PerPool};

use super::build::TxBuilder;
use super::raw_tx::encoded;
use super::Refused;

/// Nullifier for note tag `tag`: little-endian (canonical in every pool's field)
pub fn nullifier(tag: u32) -> Nullifier {
    Nullifier(le_bytes(tag))
}

/// Note commitment (`cmu` / `cmx`) for leaf `leaf`: little-endian (canonical in every pool's field)
pub fn commitment(leaf: u32) -> NoteCommitment {
    NoteCommitment(le_bytes(leaf))
}

/// Where one transaction is minted: `nonce` = the chain's mint counter (makes every tx's bytes
/// unique: the coinbase's extranonce, every other one's lock time)
pub(super) struct At<'a> {
    pub(super) height: BlockHeight,
    pub(super) upgrades: &'a LocalNetwork,
    pub(super) nonce: u32,
}

/// One transaction's bytes (`prevouts` = its spends, already resolved to outpoints), or the rule
/// no consensus encoding of it could pass
pub(super) fn transaction(
    tx: &TxBuilder,
    prevouts: Vec<OutPoint>,
    coinbase: bool,
    at: At,
) -> Result<Vec<u8>, Refused> {
    let version = version(tx, &at)?;
    let branch = u32::from(BranchId::for_height(at.upgrades, at.height));

    let transparent = match coinbase {
        true => coinbase_transparent(tx, &at)?,
        false => transparent(tx, prevouts)?,
    };
    let balances = &tx.balances;
    let orchard = || actions(&tx.orchard_actions, balances.orchard, "orchard", coinbase, &at);
    let ironwood = || actions(&tx.ironwood_actions, balances.ironwood, "ironwood", coinbase, &at);

    // lock time: always final (every input's sequence = u32::MAX)
    let lock_time = if coinbase { 0 } else { at.nonce };
    // ZIP 203: an NU5+ coinbase expires at its height (its txid's only height commitment: v5
    // txids skip scriptSig)
    let nu5 = at.upgrades.is_nu_active(NetworkUpgrade::Nu5, at.height);
    let expiry = if coinbase && nu5 { at.height } else { BlockHeight::from(0) };
    let (branch, body) = match version {
        TxVersion::V6 => {
            let body = V6TransactionBodyBytes::from_parts(
                transparent,
                sapling(tx, &at),
                orchard(),
                ironwood(),
            );
            (Some(branch), TransactionBodyBytes::V6(body))
        }
        TxVersion::V5 => {
            let body = V5TransactionBodyBytes::from_parts(transparent, sapling(tx, &at), orchard());
            (Some(branch), TransactionBodyBytes::V5(body))
        }
        _ => {
            let (sapling, binding_sig) = match version.has_sapling() {
                true => sapling_v4(tx, &at),
                false => (None, None),
            };
            let sprout = sprout(tx.sprout_balance);
            let body =
                LegacyTransactionBodyBytes::from_parts(transparent, sapling, sprout, binding_sig);
            (None, TransactionBodyBytes::Legacy(body.expect("a binding sig beside its bundle")))
        }
    };

    let tx = TransactionBytes::from_parts(version, branch, lock_time, expiry, body);
    Ok(encoded(&tx.expect("the body its version() carries")).1)
}

/// The format a node at `height` writes for this content
///
/// - Ironwood → v6
/// - Sprout → v4 (v5 dropped JoinSplits)
/// - else NU5 → v5, Sapling → v4, Overwinter → v3, before → v1
fn version(tx: &TxBuilder, at: &At) -> Result<TxVersion, Refused> {
    let active = |upgrade| at.upgrades.is_nu_active(upgrade, at.height);
    let require = |upgrade, used: bool| match !used || active(upgrade) {
        true => Ok(()),
        false => Err(Refused::Inactive(upgrade)),
    };
    let used = PerPool {
        sapling: !tx.sapling_spends.is_empty() || !tx.sapling_outputs.is_empty(),
        orchard: !tx.orchard_actions.is_empty(),
        ironwood: !tx.ironwood_actions.is_empty(),
    };
    for (pool, used) in used.iter() {
        require(pool.activation_upgrade(), *used)?;
    }
    let sprout = tx.sprout_balance != 0;
    // v4 = the one format carrying JoinSplits here
    require(NetworkUpgrade::Sapling, sprout)?;
    let (orchard, ironwood) = (used.orchard, used.ironwood);
    assert!(
        !(sprout && (orchard || ironwood)),
        "sprout_balance() beside Orchard / Ironwood: no format carries both"
    );
    assert!(
        used.sapling || tx.balances.sapling == 0,
        "value_balance(Sapling) with no Sapling spend or output (an empty bundle carries no balance)"
    );

    Ok(match () {
        _ if ironwood => TxVersion::V6,
        _ if sprout => TxVersion::V4,
        _ if active(NetworkUpgrade::Nu5) => TxVersion::V5,
        _ if active(NetworkUpgrade::Sapling) => TxVersion::V4,
        _ if active(NetworkUpgrade::Overwinter) => TxVersion::V3,
        _ => TxVersion::Sprout(1),
    })
}

/// Null prevout, script = BIP 34 height then the extranonce (a coinbase script holds ≥ 2 bytes)
fn coinbase_transparent(tx: &TxBuilder, at: &At) -> Result<LegacyTransparentBundleBytes, Refused> {
    if !tx.spends.is_empty() {
        return Err(Refused::CoinbaseSpends);
    }
    let script = [bip34(u32::from(at.height)), push(&at.nonce.to_le_bytes())].concat();
    let script = Script(Code(script));
    let input = LegacyTransparentInputBytes::from_parts(
        (&OutPoint::NULL).into(),
        (&script).into(),
        u32::MAX,
    );
    Ok(LegacyTransparentBundleBytes::from_parts(vec![input], outputs(tx)?))
}

/// Empty script sigs (nothing here verifies a signature)
fn transparent(
    tx: &TxBuilder,
    prevouts: Vec<OutPoint>,
) -> Result<LegacyTransparentBundleBytes, Refused> {
    let input = |prevout: &OutPoint| {
        LegacyTransparentInputBytes::from_parts(
            prevout.into(),
            (&Script::default()).into(),
            u32::MAX,
        )
    };
    let inputs = prevouts.iter().map(input).collect();
    Ok(LegacyTransparentBundleBytes::from_parts(inputs, outputs(tx)?))
}

fn outputs(tx: &TxBuilder) -> Result<Vec<TransparentOutputBytes>, Refused> {
    let output = |(script, zats): &(Script, u64)| {
        let value = Zatoshis::from_u64(*zats).map_err(|_| Refused::PastSupply)?;
        let value = TransparentOutputValueBytes::from_i64(ZatBalance::from(value).into());
        Ok(TransparentOutputBytes::from_parts(value, script.into()))
    };
    tx.pays.iter().map(output).collect()
}

/// One JoinSplit: `vpub_new − vpub_old` = the balance (+ = out of Sprout)
fn sprout(balance: i64) -> Option<SproutBundleBytes> {
    if balance == 0 {
        return None;
    }
    assert!(Zatoshis::from_nonnegative_i64(balance.abs()).is_ok(), "{}", Refused::PastSupply);
    let (vpub_old, vpub_new) = match balance < 0 {
        true => (balance.unsigned_abs(), 0),
        false => (0, balance.unsigned_abs()),
    };
    let joinsplit = SproutJoinSplitBytes::from_parts(
        vpub_old,
        vpub_new,
        [0; 32],            // anchor
        [[1; 32], [2; 32]], // nullifiers
        [[3; 32], [4; 32]], // commitments
        [5; 32],            // ephemeral key
        [6; 32],            // random seed
        [[7; 32], [8; 32]], // macs
        SproutProofBytes::Groth([9; 192]),
        [[10; 601]; 2],
    );
    let bundle = SproutBundleBytes::from_parts(vec![joinsplit], [11; 32], [12; 64]);
    Some(bundle.expect("one JoinSplit"))
}

/// v4 layout: anchor, proof, signature inline in each description, binding sig beside the bundle
fn sapling_v4(tx: &TxBuilder, at: &At) -> (Option<V4SaplingBundleBytes>, Option<[u8; 64]>) {
    let spend = |(index, tag): (usize, &u32)| {
        SaplingSpendV4Bytes::from_parts(
            filler(at, "sapling spend", "cv", index),
            [0; 32], // anchor
            le_bytes(*tag),
            filler(at, "sapling spend", "rk", index),
            filler(at, "sapling spend", "zkproof", index),
            filler(at, "sapling spend", "sig", index),
        )
    };
    let output = |(index, leaf): (usize, &u32)| {
        SaplingOutputV4Bytes::from_parts(
            filler(at, "sapling output", "cv", index),
            le_bytes(*leaf),
            filler(at, "sapling output", "epk", index),
            filler(at, "sapling output", "enc", index),
            filler(at, "sapling output", "out", index),
            filler(at, "sapling output", "zkproof", index),
        )
    };
    let bundle = V4SaplingBundleBytes::from_parts(
        balance(tx.balances.sapling),
        tx.sapling_spends.iter().enumerate().map(spend).collect(),
        tx.sapling_outputs.iter().enumerate().map(output).collect(),
    );
    let binding_sig = (!bundle.is_empty()).then(|| filler(at, "sapling", "binding sig", 0));
    (Some(bundle), binding_sig)
}

/// v5 / v6 layout (ZIP 225): descriptions, then one anchor, the proofs and the signatures
fn sapling(tx: &TxBuilder, at: &At) -> Option<SaplingBundleBytes> {
    let (spends, outputs) = (&tx.sapling_spends, &tx.sapling_outputs);
    if spends.is_empty() && outputs.is_empty() {
        return None;
    }
    let spend = |(index, tag): (usize, &u32)| {
        SaplingSpendBytes::from_parts(
            filler(at, "sapling spend", "cv", index),
            le_bytes(*tag),
            filler(at, "sapling spend", "rk", index),
        )
    };
    let output = |(index, leaf): (usize, &u32)| {
        SaplingOutputBytes::from_parts(
            filler(at, "sapling output", "cv", index),
            le_bytes(*leaf),
            filler(at, "sapling output", "epk", index),
            filler(at, "sapling output", "enc", index),
            filler(at, "sapling output", "out", index),
        )
    };
    let each = |count: usize, bundle: &str, field: &str| {
        (0..count).map(|index| filler(at, bundle, field, index)).collect()
    };
    let bundle = SaplingBundleBytes::from_parts(
        spends.iter().enumerate().map(spend).collect(),
        outputs.iter().enumerate().map(output).collect(),
        balance(tx.balances.sapling),
        (!spends.is_empty()).then_some([0; 32]),
        each(spends.len(), "sapling spend", "zkproof"),
        (0..spends.len()).map(|index| filler(at, "sapling spend", "sig", index)).collect(),
        each(outputs.len(), "sapling output", "zkproof"),
        Some(filler(at, "sapling", "binding sig", 0)),
    );
    Some(bundle.expect("an anchor per spending bundle, a proof per description"))
}

/// The Orchard or Ironwood bundle (`label` names which): one shape
fn actions(
    actions: &[(u32, u32)],
    zats: i64,
    label: &str,
    coinbase: bool,
    at: &At,
) -> Option<OrchardBundleBytes> {
    if actions.is_empty() {
        assert_eq!(
            zats, 0,
            "value_balance({label}) with no action (an empty bundle carries no balance)"
        );
        return None;
    }
    let action = |(index, (tag, leaf)): (usize, &(u32, u32))| {
        OrchardActionBytes::from_parts(
            filler(at, label, "cv_net", index),
            le_bytes(*tag),
            filler(at, label, "rk", index),
            le_bytes(*leaf),
            filler(at, label, "epk", index),
            filler(at, label, "enc", index),
            filler(at, label, "out", index),
        )
    };
    let sig = |index| filler(at, label, "spend auth sig", index);
    let bundle = OrchardBundleBytes::from_parts(
        actions.iter().enumerate().map(action).collect(),
        // spends + outputs (a coinbase only creates notes)
        if coinbase { 0b10 } else { 0b11 },
        balance(zats),
        [0; 32], // anchor
        vec![0x5a; Proof::expected_proof_size(actions.len())],
        (0..actions.len()).map(sig).collect(),
        filler(at, label, "binding sig", 0),
    );
    Some(bundle.expect("a signature per action"))
}

/// Value balance as its wire field, within the supply
fn balance(zats: i64) -> i64 {
    assert!(ZatBalance::from_i64(zats).is_ok(), "{}", Refused::PastSupply);
    zats
}

fn le_bytes(tag: u32) -> [u8; 32] {
    let mut bytes = [0; 32];
    bytes[..4].copy_from_slice(&tag.to_le_bytes());
    bytes
}

/// `N` bytes no other field of any minted transaction shares: SHA-256d over (nonce, what, index)
fn filler<const N: usize>(at: &At, bundle: &str, field: &str, index: usize) -> [u8; N] {
    let seed =
        [&at.nonce.to_le_bytes()[..], bundle.as_bytes(), field.as_bytes(), &index.to_le_bytes()]
            .concat();
    let blocks = (0u32..).map(|counter| sha256d(&[&seed[..], &counter.to_le_bytes()].concat()));
    let bytes: Vec<u8> = blocks.flatten().take(N).collect();
    bytes.try_into().expect("took N bytes")
}

/// BIP 34 height push: `OP_0`, `OP_1`..`OP_16`, else minimal little-endian (`CScriptNum`)
pub(super) fn bip34(height: u32) -> Vec<u8> {
    match height {
        0 => vec![0x00],
        1..=16 => vec![0x50 + u8::try_from(height).expect("1..=16")],
        _ => {
            let mut number: Vec<u8> = height.to_le_bytes().into_iter().collect();
            while number.last() == Some(&0) {
                number.pop();
            }
            // top bit = sign: one more byte keeps it positive
            if number.last().is_some_and(|byte| byte & 0x80 != 0) {
                number.push(0);
            }
            push(&number)
        }
    }
}

fn push(bytes: &[u8]) -> Vec<u8> {
    let len = u8::try_from(bytes.len()).expect("a short push");
    [&[len][..], bytes].concat()
}
