//! [`TransparentAddressReader`]: typed reads of the three maps over any view of them

use std::num::NonZeroUsize;

use zcash_protocol::consensus::BlockHeight;
use zingod_persistence::{MapRead, View};

use crate::{
    address::ReceiverKey,
    layout::{
        decode_pq_receive, decode_receive, decode_spend, encode_pq_receive_key, encode_receive_key,
        encode_spent_key, PqReceiveKey, ReceiveKey, Received, Spend, SPENT_KEY,
    },
    DEFAULT_MAX_ADDRESS_ROWS, PQ_RECEIVES, RECEIVES, SPENT,
};

/// One state of the three maps, read as of `tip` (a served tip: rows above it unseen)
///
/// - `max_rows` = receives one request may walk, across all its addresses
#[derive(Clone)]
pub struct TransparentAddressReader<V> {
    view: V,
    tip: Option<BlockHeight>,
    max_rows: NonZeroUsize,
}

impl<V> std::fmt::Debug for TransparentAddressReader<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransparentAddressReader")
            .field("tip", &self.tip)
            .field("max_rows", &self.max_rows)
            .finish_non_exhaustive()
    }
}

impl<V: View> TransparentAddressReader<V> {
    /// `view` of a store opened with [`schema`](crate::schema), as of its own tip
    pub fn new(view: V) -> Self {
        let tip = view.tip().map(|tip| tip.height);
        Self { view, tip, max_rows: DEFAULT_MAX_ADDRESS_ROWS }
    }

    /// Rows above `tip` unseen (a view ahead of the tip it serves)
    pub fn as_of(mut self, tip: BlockHeight) -> Self {
        self.tip = self.tip.min(Some(tip));
        self
    }

    /// Overrides [`DEFAULT_MAX_ADDRESS_ROWS`]
    pub fn with_max_rows(mut self, max_rows: NonZeroUsize) -> Self {
        self.max_rows = max_rows;
        self
    }

    pub(crate) fn view(&self) -> &V {
        &self.view
    }

    pub(crate) fn max_rows(&self) -> NonZeroUsize {
        self.max_rows
    }
}

impl<V: MapRead> TransparentAddressReader<V> {
    /// Receives of `receiver` from height `start` to the tip, both inclusive, ascending
    ///
    /// - `None` = more than `limit` (walk stops there, never truncates)
    pub(crate) fn receives(
        &self,
        receiver: ReceiverKey,
        start: BlockHeight,
        limit: usize,
    ) -> Option<Vec<Received>> {
        // start past the tip: nothing held
        let Some(tip) = self.tip.filter(|&tip| start <= tip) else {
            return Some(Vec::new());
        };
        // key-range end, exclusive: the height after the tip
        let end = tip + 1;
        match receiver {
            ReceiverKey::Address(address) => {
                let from = encode_receive_key(&ReceiveKey::first(address, start));
                let to = encode_receive_key(&ReceiveKey::first(address, end));
                let rows = self.view.map(RECEIVES).range(&from, &to, limit)?;
                let rows = rows.iter().map(|(key, value)| {
                    let key = key[..].try_into().expect("receives: RECEIVE_KEY-wide keys");
                    let value = value[..].try_into().expect("receives: RECEIVE_VALUE-wide values");
                    decode_receive(key, value).received()
                });
                Some(rows.collect())
            }
            ReceiverKey::Pq(lock) => {
                let from = encode_pq_receive_key(&PqReceiveKey::first(lock, start));
                let to = encode_pq_receive_key(&PqReceiveKey::first(lock, end));
                let rows = self.view.map(PQ_RECEIVES).range(&from, &to, limit)?;
                let rows = rows.iter().map(|(key, value)| {
                    let key = key[..].try_into().expect("pq_receives: PQ_RECEIVE_KEY-wide keys");
                    let value =
                        value[..].try_into().expect("pq_receives: RECEIVE_VALUE-wide values");
                    decode_pq_receive(key, value).received()
                });
                Some(rows.collect())
            }
        }
    }

    /// Each of `receivers`' [`receives`](Self::receives) from height `start` (inclusive) that
    /// nothing has spent, in `receivers` order (one batched spend lookup across all of them)
    ///
    /// - `limit` = rows across all of them
    pub(crate) fn unspent(
        &self,
        receivers: &[ReceiverKey],
        start: BlockHeight,
        limit: usize,
    ) -> Option<Vec<Vec<Received>>> {
        let mut left = limit;
        let mut received: Vec<Vec<Received>> = Vec::with_capacity(receivers.len());
        for &receiver in receivers {
            let rows = self.receives(receiver, start, left)?;
            left -= rows.len();
            received.push(rows);
        }
        let keys: Vec<Received> = received.iter().flatten().copied().collect();
        let mut spends = self.spends_of(&keys).into_iter();
        Some(
            received
                .into_iter()
                .map(|rows| {
                    rows.into_iter()
                        .filter(|_| spends.next().expect("one spend lookup per receive").is_none())
                        .collect()
                })
                .collect(),
        )
    }

    /// What spent each of `received` at or below the tip, in `received` order (one
    /// `map(SPENT).values(..)` batch)
    pub(crate) fn spends_of(&self, received: &[Received]) -> Vec<Option<Spend>> {
        let keys: Vec<[u8; SPENT_KEY]> =
            received.iter().map(|output| encode_spent_key(&output.txid, output.vout)).collect();
        let keys: Vec<&[u8]> = keys.iter().map(|key| &key[..]).collect();
        let values = self.view.map(SPENT).values(&keys).into_iter();
        let spend = |value: &[u8]| {
            let spend = decode_spend(value.try_into().expect("spent: SPEND-wide values"));
            (Some(spend.height) <= self.tip).then_some(spend)
        };
        values.map(|value| value.as_deref().and_then(spend)).collect()
    }
}
