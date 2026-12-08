//! Typed reads over any `SequenceRead` view (an `NfsPublication`'s layered view, the durable store
//! alike)
//!
//! - one reader = one pinned state: a commit or reorg landing mid-stream cannot move it
//! - clone = the view's clone (pointer copies)

use bytes::Bytes;
use zcash_protocol::consensus::BlockHeight;
use zcash_protocol::BlockHash;
use zingod_persistence::{OverlayView, SequenceRead, View};

use crate::{encode::record_hash, BLOCKS};

/// Records one [`CompactBlockV2Reader::range`] reads (one index walk + one readahead)
const WINDOW_RECORDS: u32 = 256;

#[derive(Clone)]
pub struct CompactBlockV2Reader<V> {
    view: V,
}

impl<V: SequenceRead> CompactBlockV2Reader<V> {
    pub fn new(view: V) -> Self {
        Self { view }
    }

    pub(crate) fn view(&self) -> &V {
        &self.view
    }

    /// Framed, wire-ready
    pub fn block(&self, at: BlockHeight) -> Option<Bytes> {
        self.view.sequence(BLOCKS).record(u64::from(at))
    }

    /// Hash of the block held at `at` (`None` = not held), off the record's head
    pub fn block_hash(&self, at: BlockHeight) -> Option<BlockHash> {
        let record = self.block(at)?;
        let hash = record_hash(&record);
        Some(hash.unwrap_or_else(|| panic!("compact_block_v2: record at {at} carries its hash")))
    }

    /// Records from `first` toward `last` (both inclusive, both held, either direction) in walk
    /// order, plus the last height reached
    ///
    /// - <= [`WINDOW_RECORDS`] read, cut to `budget` bytes (always >= 1 record)
    pub(crate) fn range(
        &self,
        first: BlockHeight,
        last: BlockHeight,
        budget: usize,
    ) -> (Vec<Bytes>, BlockHeight) {
        let descending = first > last;
        let far = match descending {
            false => (first + (WINDOW_RECORDS - 1)).min(last),
            true => first.saturating_sub(WINDOW_RECORDS - 1).max(last),
        };
        let (low, high) = (first.min(far), first.max(far));
        let mut records = self.view.sequence(BLOCKS).records(u64::from(low)..u64::from(high) + 1);
        if descending {
            records.reverse();
        }
        let mut bytes = 0;
        let kept = records
            .iter()
            .take_while(|record| {
                bytes += record.len();
                bytes <= budget
            })
            .count()
            .max(1);
        records.truncate(kept);
        let walked = u32::try_from(kept - 1).expect("kept <= WINDOW_RECORDS");
        let reached = if descending { first - walked } else { first + walked };
        (records, reached)
    }
}

/// NFS publication's seam: its layer above the durable records
impl<V: SequenceRead> CompactBlockV2Reader<OverlayView<V>> {
    /// Last durable height, inclusive (`None` = nothing durable)
    pub(crate) fn durable(&self) -> Option<BlockHeight> {
        self.view.durable().tip().map(|tip| tip.height)
    }

    /// In the layer above the durable records: RAM, no page touched (`None` = ask `block`)
    pub fn resident_block(&self, height: BlockHeight) -> Option<Bytes> {
        (Some(height) > self.durable()).then(|| self.block(height)).flatten()
    }
}

impl<V: View> std::fmt::Debug for CompactBlockV2Reader<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactBlockV2Reader").field("tip", &self.view.tip()).finish()
    }
}
