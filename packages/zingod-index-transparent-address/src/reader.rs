//! [`TransparentAddressReader`]: typed reads of the three maps over any view of them

use std::num::NonZeroUsize;

use zcash_protocol::consensus::BlockHeight;
use zingod_persistence::{MapRead, MapTable, View};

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

/// Map holding `receiver`'s receives
fn receives_map(receiver: ReceiverKey) -> MapTable {
    match receiver {
        ReceiverKey::Address(_) => RECEIVES,
        ReceiverKey::Pq(_) => PQ_RECEIVES,
    }
}

/// Lowest key of `receiver`'s receives at `height`, in [`receives_map`]
fn first_key(receiver: ReceiverKey, height: BlockHeight) -> Vec<u8> {
    match receiver {
        ReceiverKey::Address(address) => {
            encode_receive_key(&ReceiveKey::first(address, height)).to_vec()
        }
        ReceiverKey::Pq(lock) => encode_pq_receive_key(&PqReceiveKey::first(lock, height)).to_vec(),
    }
}

/// One [`receives_map`] row of `receiver`
fn received(receiver: ReceiverKey, key: &[u8], value: &[u8]) -> Received {
    let value = value.try_into().expect("receive maps: RECEIVE_VALUE-wide values");
    match receiver {
        ReceiverKey::Address(_) => {
            let key = key.try_into().expect("receives: RECEIVE_KEY-wide keys");
            decode_receive(key, value).received()
        }
        ReceiverKey::Pq(_) => {
            let key = key.try_into().expect("pq_receives: PQ_RECEIVE_KEY-wide keys");
            decode_pq_receive(key, value).received()
        }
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
        let (from, to) = (first_key(receiver, start), first_key(receiver, tip + 1));
        let rows = self.view.map(receives_map(receiver)).range(&from, &to, limit)?;
        Some(rows.iter().map(|(key, value)| received(receiver, key, value)).collect())
    }

    /// `receiver`'s first `at_most` unspent [`receives`](Self::receives) from height `start`
    /// (inclusive), then every later one at the last's height
    ///
    /// - walks only the rows it answers from + the spent ones between them, each taken off `left`
    /// - `None` = more than `left` (as [`receives`](Self::receives))
    fn first_unspent(
        &self,
        receiver: ReceiverKey,
        start: BlockHeight,
        at_most: NonZeroUsize,
        left: &mut usize,
    ) -> Option<Vec<Received>> {
        let Some(tip) = self.tip.filter(|&tip| start <= tip) else {
            return Some(Vec::new());
        };
        let map = self.view.map(receives_map(receiver));
        let (mut from, mut to) = (first_key(receiver, start), first_key(receiver, tip + 1));
        let mut unspent: Vec<Received> = Vec::new();
        loop {
            let wanted = at_most.get().checked_sub(unspent.len()).filter(|&more| more > 0);
            // one past `left`: a row over the budget refuses, never truncates
            let rows = wanted.unwrap_or(at_most.get()).min(left.saturating_add(1));
            let rows = NonZeroUsize::new(rows).expect("at least 1 wanted, at least 1 past `left`");
            let (rows, next) = map.page(&from, &to, rows);
            *left = left.checked_sub(rows.len())?;
            let rows: Vec<Received> =
                rows.iter().map(|(key, value)| received(receiver, key, value)).collect();
            let spends = self.spends_of(&rows);
            let live = rows.into_iter().zip(spends).filter(|(_, spend)| spend.is_none());
            unspent.extend(live.map(|(row, _)| row));
            let Some(next) = next else {
                return Some(unspent);
            };
            from = next.to_vec();
            if let Some(last) = unspent.last().filter(|_| unspent.len() >= at_most.get()) {
                to = first_key(receiver, last.height + 1);
            }
        }
    }

    /// Each of `receivers`' first `at_most` unspent receives from height `start` (inclusive) +
    /// the rest of that last one's height, in `receivers` order
    ///
    /// - enough for the first `at_most` of all of them merged by height
    /// - `limit` = rows walked across all of them
    pub(crate) fn first_unspent_of(
        &self,
        receivers: &[ReceiverKey],
        start: BlockHeight,
        at_most: NonZeroUsize,
        limit: usize,
    ) -> Option<Vec<Vec<Received>>> {
        let mut left = limit;
        receivers
            .iter()
            .map(|&receiver| self.first_unspent(receiver, start, at_most, &mut left))
            .collect()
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
