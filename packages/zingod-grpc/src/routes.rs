//! One module per route group, its handlers (registry + dispatch: [`crate::service`]; index reads
//! on [`crate::read_pool`])

mod args;
pub(super) mod blocks;
pub(super) mod deprecated_nullifiers;
pub(super) mod info;
pub(super) mod mempool;
#[cfg(feature = "lcp-v2")]
pub(super) mod tip_stream;
pub(super) mod transactions;
pub(super) mod transparent_address;
pub(super) mod tree_state;
#[cfg(feature = "lcp-v2")]
pub(super) mod v2;
#[cfg(feature = "verification")]
pub(super) mod verification;
