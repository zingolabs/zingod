//! Consensus rules a transaction's own bytes, the next block and Zingod's UTXO set decide
//! (`book/src/contributors/architecture.md` §5): a submission's precheck, and a peer quorum's
//! admission
//!
//! - consensus only: fee floors = node policy (carried by the peer quorum, never second-guessed)
//! - never run: proofs, signatures, scripts, coinbase maturity (the quorum's validators ran them)

use zcash_protocol::consensus::{BlockHeight, BranchId};
use zcash_protocol::local_consensus::LocalNetwork;
use zcash_protocol::value::Zatoshis;
use zcash_protocol::TxId;
use zcash_transparent::bundle::OutPoint;
use zingod_primitives::types::{Fee, FeeError, Transaction};
use zingod_source::{decode_prepared, decode_transaction, Prepared};

use crate::chain_view_snapshot::ChainViewSnapshot;
use crate::ports::UnspentOutputs;

/// What a transaction must be valid in: the block above the verified best
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NextBlock {
    pub(crate) height: BlockHeight,
    pub(crate) branch: BranchId,
}

impl NextBlock {
    pub(crate) fn above(best: BlockHeight, schedule: &LocalNetwork) -> Self {
        let height = best + 1;
        Self { height, branch: BranchId::for_height(schedule, height) }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum Refused {
    #[error("malformed transaction: {0}")]
    Malformed(String),
    #[error("a coinbase transaction (never relayed)")]
    Coinbase,
    #[error("tx-expiring-soon: expiry height {expiry} is below the next block {next}")]
    Expired { expiry: u32, next: u32 },
    #[error("built for consensus branch {built:?}, the next block's is {next:?}")]
    Branch { built: BranchId, next: BranchId },
    #[error(transparent)]
    Fee(#[from] FeeError),
    #[error("prevout {txid}:{vout} neither in the served UTXO set nor a held transaction's")]
    UnknownPrevout { txid: TxId, vout: u32 },
}

impl Refused {
    /// A later round may pass it (the served tip or the mempool catching up to its parent)
    pub(crate) fn retried(&self) -> bool {
        matches!(self, Self::UnknownPrevout { .. })
    }
}

/// Expiry (ZIP 203: invalid in any block above it) + the branch v5+ signs for
pub(crate) fn valid_in(prepared: &Prepared, next: NextBlock) -> Result<(), Refused> {
    if let Some(expiry) = prepared.expiry_height.filter(|&expiry| next.height > expiry) {
        let (expiry, next) = (u32::from(expiry), u32::from(next.height));
        return Err(Refused::Expired { expiry, next });
    }
    match prepared.branch.filter(|&built| built != next.branch) {
        Some(built) => Err(Refused::Branch { built, next: next.branch }),
        None => Ok(()),
    }
}

/// Every check a peer quorum's transaction must pass here → its fee
///
/// - `prevouts` = each input's value, in order, unspent (served UTXO set, else a held
///   transaction's output): one batch per transaction (one served set prices it)
pub(crate) fn admissible(
    raw: &[u8],
    next: NextBlock,
    prevouts: impl FnOnce(&[OutPoint]) -> Vec<Option<Zatoshis>>,
) -> Result<Zatoshis, Refused> {
    let (prepared, tx) =
        decode_prepared(raw).map_err(|cause| Refused::Malformed(cause.to_string()))?;
    valid_in(&prepared, next)?;
    paid(&tx, prevouts)
}

/// Fee `tx` leaves (`prevouts` as [`admissible`]'s; an outpoint's value never changes, so a fee
/// that comes out = exact)
fn paid(
    tx: &Transaction,
    prevouts: impl FnOnce(&[OutPoint]) -> Vec<Option<Zatoshis>>,
) -> Result<Zatoshis, Refused> {
    let values = prevouts(&tx.transparent.inputs);
    let mut spent = Zatoshis::ZERO;
    for (at, input) in tx.transparent.inputs.iter().enumerate() {
        let unknown = || Refused::UnknownPrevout { txid: *input.txid(), vout: input.n() };
        let value = values.get(at).copied().flatten().ok_or_else(unknown)?;
        spent = (spent + value).ok_or(Refused::Fee(FeeError::Overflow))?;
    }
    match tx.fee(spent)? {
        Fee::Paid(fee) => Ok(fee),
        Fee::Coinbase => Err(Refused::Coinbase),
    }
}

/// Each of `inputs`' values: the served UTXO set's, else a held transaction's output (a parent
/// still unmined)
pub(crate) fn prevout_values(
    view: &ChainViewSnapshot,
    utxos: &dyn UnspentOutputs,
    inputs: &[OutPoint],
) -> Vec<Option<Zatoshis>> {
    let held = |at: &OutPoint| {
        let parent = view.mempool.get(at.txid())?;
        let tx = decode_transaction(parent.raw()).ok()?;
        let index = usize::try_from(at.n()).expect("u32 fits usize");
        tx.transparent.outputs.get(index).map(|output| output.value)
    };
    let served = utxos.values(inputs).unwrap_or_else(|| vec![None; inputs.len()]);
    inputs.iter().zip(served).map(|(at, served)| served.or_else(|| held(at))).collect()
}

impl ChainViewSnapshot {
    /// What `raw` pays: its fee + its ZIP 317 logical actions
    ///
    /// - `None` = no exact fee here: undecodable, a coinbase, overspent, or a prevout neither in
    ///   `utxos` nor a held transaction's
    pub fn fee_paid(&self, utxos: &dyn UnspentOutputs, raw: &[u8]) -> Option<(Zatoshis, u32)> {
        let (prepared, tx) = decode_prepared(raw).ok()?;
        let fee = paid(&tx, |inputs| prevout_values(self, utxos, inputs)).ok()?;
        Some((fee, prepared.logical_actions))
    }
}

#[cfg(test)]
mod tests {
    use std::slice;

    use zcash_protocol::consensus::NetworkType;
    use zingod_primitives::protocol::compiled_schedule;
    use zingod_source::testing::{h, p2pkh, raw_transaction, raw_transparent, raw_v5};

    use super::*;

    /// Real bytes vs the block above mainnet 3,428,142 (NU6.3's first)
    ///
    /// - known-prevout spend passes with its fee
    /// - each rule refuses by name (unknown prevout alone retried)
    #[test]
    fn each_consensus_rule_refuses_by_name_and_only_an_unknown_prevout_is_retried() {
        let mainnet = compiled_schedule(NetworkType::Main).expect("compiled");
        let next = NextBlock::above(h(3_428_142), &mainnet);
        assert_eq!(next, NextBlock { height: h(3_428_143), branch: BranchId::Nu6_3 });

        let alice = p2pkh([0xaa; 20]);
        let known = OutPoint::new([1; 32], 0);
        let unknown = OutPoint::new([2; 32], 3);
        let coinbase_input = OutPoint::new([0; 32], u32::MAX);
        let zats = |n: u64| Zatoshis::from_u64(n).expect("zats");
        let utxos = |inputs: &[OutPoint]| {
            inputs.iter().map(|at| (*at == known).then(|| zats(10_000))).collect()
        };

        let (_, pays) = raw_transparent(slice::from_ref(&known), &[(&alice, 9_000)]);
        let (_, overpays) = raw_transparent(slice::from_ref(&known), &[(&alice, 11_000)]);
        let (_, orphan) = raw_transparent(&[unknown], &[(&alice, 1)]);
        let (_, coinbase) = raw_transparent(&[coinbase_input], &[(&alice, 1)]);
        let (_, lasting) = raw_transaction(1, 3_428_143);
        let (_, expired) = raw_transaction(2, 3_428_142);
        let (_, nu6_3) = raw_v5(BranchId::Nu6_3, 3, 0);
        let (_, nu6_2) = raw_v5(BranchId::Nu6_2, 4, 0);
        type Admitted = Result<Zatoshis, Refused>;
        let malformed =
            Refused::Malformed("malformed consensus bytes: failed to fill whole buffer".into());
        let rows: [(&str, &[u8], Admitted, bool); 9] = [
            ("pays 9,000 of 10,000", &pays, Ok(zats(1_000)), false),
            ("pays 11,000 of 10,000", &overpays, Err(Refused::Fee(FeeError::Negative)), false),
            (
                "spends an unknown prevout",
                &orphan,
                Err(Refused::UnknownPrevout { txid: TxId::from_bytes([2; 32]), vout: 3 }),
                true,
            ),
            ("a coinbase", &coinbase, Err(Refused::Coinbase), false),
            ("expires in the next block", &lasting, Ok(zats(0)), false),
            (
                "expired below it",
                &expired,
                Err(Refused::Expired { expiry: 3_428_142, next: 3_428_143 }),
                false,
            ),
            ("signed for NU6.3", &nu6_3, Ok(zats(0)), false),
            (
                "signed for NU6.2",
                &nu6_2,
                Err(Refused::Branch { built: BranchId::Nu6_2, next: next.branch }),
                false,
            ),
            ("one byte short", &pays[..pays.len() - 1], Err(malformed), false),
        ];
        for (row, raw, expected, retried) in rows {
            let got = admissible(raw, next, utxos);
            assert_eq!(got, expected, "{row}");
            assert_eq!(got.err().is_some_and(|refused| refused.retried()), retried, "{row}");
        }
    }
}
