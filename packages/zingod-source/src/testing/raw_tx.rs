//! Real consensus-encoded transaction builders (v4 / v5, transparent only)

use zcash_primitives::transaction::bytes::{
    LegacyTransactionBodyBytes, LegacyTransparentBundleBytes, LegacyTransparentInputBytes,
    TransactionBodyBytes, TransactionBytes, TransparentOutputBytes, TransparentOutputValueBytes,
    V4SaplingBundleBytes, V5TransactionBodyBytes,
};
use zcash_primitives::transaction::{CompressedTransaction, TxVersion};
use zcash_protocol::consensus::BranchId;
use zcash_protocol::TxId;
use zcash_transparent::address::Script;
use zcash_transparent::bundle::OutPoint;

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
