#![doc = include_str!("../usage.md")]

#[cfg(feature = "lcp-v2")]
mod compact_block_v2;
mod fold;
mod graph;
mod indexes;
mod metrics;
mod nfs;
mod nfs_core;
mod per_index;
mod publish;
#[cfg(feature = "verification")]
mod verification_v2;

#[cfg(feature = "lcp-v2")]
pub use crate::compact_block_v2::fold_compact_block_v2;
pub use crate::indexes::{fold, schema, write_buffer, writer, FeeWiring, FoldError};
pub use crate::metrics::METRICS;
pub use crate::nfs::{Nfs, NfsError};
pub use crate::publish::{ChainParams, IndexesAtBlock, NfsPublication, Published, Views};
#[cfg(feature = "verification")]
pub use crate::verification_v2::fold_verification_v2;
