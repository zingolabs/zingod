#![doc = include_str!("../usage.md")]

use zcash_protocol::consensus::NetworkType;
use zingod_persistence::{Schema, Tables};
use zingod_sync::IndexKind;

mod heights;
mod nodes;
mod reader;
mod serve;
#[cfg(feature = "lcp-v2")]
mod streamed;
mod subtrees;
mod tables;
mod writer;

pub use reader::TreeStateReader;
pub use serve::ServeError;
#[cfg(feature = "lcp-v2")]
pub use streamed::fold_with_nodes;
pub use writer::{fold, FoldError, TreeStateIndexWriter};

#[cfg(not(feature = "lcp-v2"))]
const FORMAT: u16 = 1;

/// Levels 8..=31 retain every index (a default build's directory = refused at open)
#[cfg(feature = "lcp-v2")]
const FORMAT: u16 = 2;

const TABLES: Tables = Tables::new(&tables::SEQUENCES, &[]);

/// Store layout on `network` (`zingod` opens and verifies by it)
pub const fn schema(network: NetworkType) -> Schema {
    zingod_sync::schema(IndexKind::TreeState, FORMAT, network, TABLES)
}

/// Buffered heap that commits a bulk run (a `FinalizedTip` block commits at once)
///
/// - every commit syncs each level's file (~50) → 8 MiB = commit-bound in sandblast
/// - 64 MiB = durable tip too far behind between commits
pub const WRITE_BUFFER: std::num::NonZeroUsize =
    std::num::NonZeroUsize::new(16 << 20).expect("16 MiB is non-zero");
