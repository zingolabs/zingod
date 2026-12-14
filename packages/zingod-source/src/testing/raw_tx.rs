//! Real consensus-encoded transaction builders (v4 / v5 / v7, transparent only)

use zcash_primitives::transaction::bytes::{
    BundleType, BundleVariant, LegacyTransactionBodyBytes, LegacyTransparentBundleBytes,
    LegacyTransparentInputBytes, PqOutputBytes, SighashInfo, TransactionBodyBytes,
    TransactionBytes, TransparentAuthBytes, TransparentEffectsBytes, TransparentInputAuthBytes,
    TransparentInputEffectingBytes, TransparentOutputBytes, TransparentOutputValueBytes,
    V4SaplingBundleBytes, V5TransactionBodyBytes, V7AuthBundleBytes, V7EffectBundleBytes,
    V7TransactionBodyBytes, ValuePoolDeltaBytes,
};
use zcash_primitives::transaction::{CompressedTransaction, TxVersion};
use zcash_protocol::consensus::BranchId;
use zcash_protocol::TxId;
use zcash_transparent::address::Script;
use zcash_transparent::bundle::OutPoint;
use zingod_primitives::types::PqLock;

/// Real, empty v4 transaction (no inputs, outputs or bundles), distinct per `lock_time`
pub fn raw_transaction(lock_time: u32, expiry: u32) -> (TxId, Vec<u8>) {
    v4(lock_time, expiry, LegacyTransparentBundleBytes::default())
}

/// Real v4 transaction spending `spends`, paying `pays` in vout order (no shielded bundles)
///
/// - empty script sigs (nothing here verifies a signature)
/// - distinct per `spends`
pub fn raw_transparent(spends: &[OutPoint], pays: &[(&Script, u64)]) -> (TxId, Vec<u8>) {
    let inputs = spends.iter().map(|prevout| {
        LegacyTransparentInputBytes::from_parts(
            prevout.into(),
            (&Script::default()).into(),
            u32::MAX,
        )
    });
    let outputs = pays.iter().map(|(script, zats)| {
        let value = i64::try_from(*zats).expect("within the supply");
        TransparentOutputBytes::from_parts(
            TransparentOutputValueBytes::from_i64(value),
            (*script).into(),
        )
    });
    v4(0, 0, LegacyTransparentBundleBytes::from_parts(inputs.collect(), outputs.collect()))
}

/// Real, empty v5 transaction signed for `branch` (embedded in its bytes), distinct per
/// `lock_time`
pub fn raw_v5(branch: BranchId, lock_time: u32, expiry: u32) -> (TxId, Vec<u8>) {
    let body = V5TransactionBodyBytes::from_parts(Default::default(), None, None);
    let body = TransactionBodyBytes::V5(body);
    let version = TxVersion::V5;
    let tx =
        TransactionBytes::from_parts(version, Some(branch.into()), lock_time, expiry.into(), body);
    encoded(&tx.expect("a v5 body under a v5 header"))
}

/// Real v7 transaction (ZIP 248, NU8's branch) spending `spends` then `pq_spends`, paying `pays`
/// then `pq_pays` in outpoint order (ZIP 273; no shielded bundles)
///
/// - `fee` = Σ spent − Σ paid, the caller's to state (prevout values unknown here): written as
///   its transparent (+) and fee (−) value pool deltas
/// - distinct per `spends` + `pq_spends`
pub fn raw_v7_transparent(
    spends: &[OutPoint],
    pays: &[(&Script, u64)],
    pq_spends: &[OutPoint],
    pq_pays: &[(PqLock, u64)],
    fee: u64,
) -> (TxId, Vec<u8>) {
    let input =
        |prevout: &OutPoint| TransparentInputEffectingBytes::from_parts(prevout.into(), u32::MAX);
    let value = |zats: u64| {
        TransparentOutputValueBytes::from_i64(i64::try_from(zats).expect("within the supply"))
    };
    let outputs = pays
        .iter()
        .map(|(script, zats)| TransparentOutputBytes::from_parts(value(*zats), (*script).into()));
    let pq_outputs = pq_pays.iter().map(|(lock, zats)| {
        PqOutputBytes::from_parts(value(*zats), lock.format, lock.scheme, lock.commitment)
    });
    let effects = TransparentEffectsBytes::from_parts(
        spends.iter().map(input).collect(),
        outputs.collect(),
        pq_spends.iter().map(input).collect(),
        pq_outputs.collect(),
        0,
    );
    let fee = i64::try_from(fee).expect("within the supply");
    let delta = |bundle: BundleType, zats: i64| {
        ValuePoolDeltaBytes::from_parts(bundle, BundleVariant::DEFAULT, zats)
            .expect("a nonzero delta")
    };
    let deltas = match fee {
        0 => Vec::new(),
        fee => vec![delta(BundleType::TRANSPARENT, fee), delta(BundleType::FEE, -fee)],
    };
    let effects = vec![V7EffectBundleBytes::Transparent(effects)];
    let unsigned = |_: &OutPoint| {
        TransparentInputAuthBytes::from_parts(SighashInfo::V0, (&Script::default()).into())
    };
    let auth = TransparentAuthBytes::from_parts(
        spends.iter().map(unsigned).collect(),
        pq_spends.iter().map(unsigned).collect(),
    );
    // ZIP 248: transparent authorizing data present iff the bundle has inputs
    let auth = match spends.len() + pq_spends.len() {
        0 => Vec::new(),
        _ => vec![V7AuthBundleBytes::Transparent(auth)],
    };
    let body = V7TransactionBodyBytes::from_parts(deltas, effects, auth);
    let branch = u32::from(BranchId::Nu8);
    let tx = TransactionBytes::from_v7_parts(branch, 0.into(), body.expect("canonical maps"));
    encoded(&tx.expect("NU8's branch id"))
}

fn v4(lock_time: u32, expiry: u32, transparent: LegacyTransparentBundleBytes) -> (TxId, Vec<u8>) {
    let sapling = V4SaplingBundleBytes::from_parts(0, Vec::new(), Vec::new());
    let body = LegacyTransactionBodyBytes::from_parts(transparent, Some(sapling), None, None)
        .expect("no binding signature beside an empty Sapling bundle");
    let body = TransactionBodyBytes::Legacy(body);
    let tx = TransactionBytes::from_parts(TxVersion::V4, None, lock_time, expiry.into(), body);
    encoded(&tx.expect("a legacy body under a v4 header"))
}

/// `tx`'s consensus bytes + the txid librustzcash's reader computes over them
pub(super) fn encoded(tx: &TransactionBytes) -> (TxId, Vec<u8>) {
    let mut raw = Vec::new();
    tx.write(&mut raw).expect("a Vec takes every write");
    let read = CompressedTransaction::read(&raw[..]).expect("reads back what it wrote");
    (read.txid(), raw)
}
