#![doc = include_str!("../usage.md")]
#![cfg(feature = "verification")]

use zcash_protocol::consensus::NetworkType;
use zingod_persistence::{Schema, SequenceTable, Tables, Width};
use zingod_sync::IndexKind;

mod auth;
mod filter_header;
mod history;
mod reader;
mod writer;

pub use auth::encode_block_auth;
pub use filter_header::filter_header;
pub use history::{HistoryProof, LeafProof, ProofError};
pub use reader::VerificationReader;
pub use writer::{fold, FoldError, VerificationIndexWriter};

const FORMAT: u16 = 1;

const TABLES: Tables = Tables::new(&[AUTH, FILTER_HEADERS, AUTH_DATA_ROOTS, HISTORY], &[]);

/// Store layout on `network` (`zingod` opens and verifies by it)
pub const fn schema(network: NetworkType) -> Schema {
    zingod_sync::schema(IndexKind::VerificationV2, FORMAT, network, TABLES)
}

/// Buffered heap that commits a bulk run (records ≈ a header + a few digests per transaction)
pub const WRITE_BUFFER: std::num::NonZeroUsize =
    std::num::NonZeroUsize::new(64 << 20).expect("64 MiB is non-zero");

/// Record `h` = height `h`'s, in every table (`FILTER_HEADERS`, `HISTORY` read by the next fold)
pub(crate) const AUTH: SequenceTable = SequenceTable::new(0, "auth", Width::Variable);
pub(crate) const FILTER_HEADERS: SequenceTable =
    SequenceTable::new(1, "filter_headers", Width::fixed(32)).cache_writes();
pub(crate) const AUTH_DATA_ROOTS: SequenceTable =
    SequenceTable::new(2, "auth_data_roots", Width::fixed(32));
pub(crate) const HISTORY: SequenceTable =
    SequenceTable::new(3, "history", Width::Variable).cache_writes();
