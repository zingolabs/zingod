#![doc = include_str!("../usage.md")]
#![cfg(feature = "lcp-v2")]

use zcash_protocol::consensus::NetworkType;
use zingod_persistence::{Schema, SequenceTable, Tables, Width};
use zingod_primitives::types::FRONTIER_INTERVAL;
use zingod_sync::IndexKind;

mod encode;
mod filter;
mod full;
mod reader;
mod serve;
mod writer;

pub use encode::encode_compact_block_v2;
pub use filter::{
    input_item, output_item, transparent_filter, transparent_items, Gcs, INPUT_TAG, M, OUTPUT_TAG,
    P,
};
pub use full::{encode_block, encode_transaction};
pub use reader::CompactBlockV2Reader;
pub use serve::{RangeCursor, ServeError};
pub use writer::{fold, CompactBlockV2IndexWriter};

const FORMAT: u16 = 1;

const TABLES: Tables = Tables::new(&[BLOCKS], &[]);

/// Blocks per segment (= the frontier interval: a scan starts at a segment's first block)
pub const SEGMENT_BLOCKS: u32 = FRONTIER_INTERVAL;

/// Store layout on `network` (`zingod` opens and verifies by it)
pub const fn schema(network: NetworkType) -> Schema {
    zingod_sync::schema(IndexKind::CompactBlockV2, FORMAT, network, TABLES)
}

/// Buffered heap that commits a bulk run (records ≈ compact-block's: same budget)
pub const WRITE_BUFFER: std::num::NonZeroUsize =
    std::num::NonZeroUsize::new(128 << 20).expect("128 MiB is non-zero");

pub(crate) const BLOCKS: SequenceTable = SequenceTable::new(0, "blocks", Width::Variable);
