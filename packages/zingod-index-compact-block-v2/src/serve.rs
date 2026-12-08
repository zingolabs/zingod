//! `GetCompactBlockRange` one chunk at a time, stored bytes verbatim (no projection, no decode)

use bytes::Bytes;
use zcash_protocol::consensus::BlockHeight;
use zingod_persistence::{OverlayView, SequenceRead, View};
use zingod_primitives::types::HeightWalk;

use crate::CompactBlockV2Reader;

/// Ceiling on one range window's records (one chunk handed to the socket)
const WINDOW_BYTES: usize = 1 << 20;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ServeError {
    #[error("block {height} is not in the index")]
    NotFound { height: BlockHeight },
}

/// Heights in walk order, either direction: file window below the seam, layer record above it
///
/// - no `Iterator` impl (the caller routes a disk step to a read thread first)
/// - `reader` held for the whole stream: durable records, layer and seam frozen
pub struct RangeCursor<V> {
    reader: CompactBlockV2Reader<OverlayView<V>>,
    walk: HeightWalk,
}

impl<V: View> std::fmt::Debug for RangeCursor<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeCursor")
            .field("reader", &self.reader)
            .field("walk", &self.walk)
            .finish()
    }
}

impl<V: SequenceRead> RangeCursor<V> {
    /// Heights `start` to `end`, both inclusive, served no higher than `tip` (`start > end` =
    /// descending; top past `tip` clamped; no read here)
    pub fn new(
        reader: CompactBlockV2Reader<OverlayView<V>>,
        start: BlockHeight,
        end: BlockHeight,
        tip: BlockHeight,
    ) -> Result<Self, ServeError> {
        let held = reader.view().tip().map(|held| held.height.min(tip));
        let walk =
            HeightWalk::new(start, end, held).map_err(|height| ServeError::NotFound { height })?;
        Ok(Self { reader, walk })
    }

    /// Next chunk reads the files (a cold window faults: a read thread's step)
    pub fn next_touches_disk(&self) -> bool {
        self.walk.next().is_some_and(|next| Some(next) <= self.reader.durable())
    }

    /// Next wire chunk (framed records back to back, walk order), `None` once spent
    pub fn next_chunk(&mut self) -> Option<Bytes> {
        let height = self.walk.next()?;
        if !self.next_touches_disk() {
            self.walk.step_past(height);
            let record = self.reader.resident_block(height).unwrap_or_else(|| {
                panic!("compact_block_v2: layer holds every height above durable ({height})")
            });
            return Some(record);
        }
        // descending: every height left sits in the files (the layer's went first)
        let last = self.walk.last();
        let files_last = match self.walk.descending() {
            false => self.reader.durable().map_or(last, |tip| tip.min(last)),
            true => last,
        };
        let (records, reached) = self.reader.range(height, files_last, WINDOW_BYTES);
        self.walk.step_past(reached);
        Some(Bytes::from(records.concat()))
    }
}
