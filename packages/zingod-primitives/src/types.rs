//! Domain types shared across the Zingod stack: chain vocabulary + peer grouping ([`Netgroup`])

mod announced;
mod block;
#[cfg(feature = "verification")]
mod block_auth;
mod block_commitments;
mod block_ref;
mod compact_ciphertext;
mod compact_difficulty;
mod ephemeral_key;
mod equihash_solution;
mod fee;
mod finality_depth;
mod header_bytes;
mod height_walk;
mod merkle_root;
mod netgroup;
#[cfg(feature = "lcp-v2")]
mod note_ciphertexts;
mod note_commitment;
mod nullifier;
mod peer_txid;
mod per_pool;
mod subtree_root;
mod transaction;
mod transaction_location;
#[cfg(feature = "lcp-v2")]
mod tree_nodes;
mod tree_root;
mod tree_size;
mod treestate;

pub use announced::Announced;
pub use block::{Block, BodyMismatch, DecodedHeader};
#[cfg(feature = "verification")]
pub use block_auth::{ActionDigestNodes, BlockAuth, SaplingDigestNodes, TxAuth, TxDigestNodes};
pub use block_commitments::BlockCommitments;
pub use block_ref::BlockRef;
pub use compact_ciphertext::CompactCiphertext;
pub use compact_difficulty::{CompactDifficulty, CompactDifficultyError, Target};
pub use ephemeral_key::EphemeralKey;
pub use equihash_solution::EquihashSolution;
pub use fee::{BlockFees, Fee, FeeError};
pub use finality_depth::FinalityDepth;
pub use header_bytes::{HeaderBytes, HeaderError, REGTEST_SOLUTION, STANDARD_SOLUTION};
pub use height_walk::HeightWalk;
pub use merkle_root::MerkleRoot;
pub use netgroup::{Netgroup, ECLIPSE_NETGROUPS};
#[cfg(feature = "lcp-v2")]
pub use note_ciphertexts::{FullCiphertexts, NoteCiphertexts};
pub use note_commitment::NoteCommitment;
pub use nullifier::Nullifier;
pub use peer_txid::PeerTxId;
pub use per_pool::PerPool;
pub use subtree_root::SubtreeRoot;
pub use transaction::{
    OrchardAction, OrchardData, SaplingData, SaplingOutput, SaplingSpend, SproutData, Transaction,
    TransparentData, TransparentOutput,
};
pub use transaction_location::TransactionLocation;
#[cfg(feature = "lcp-v2")]
pub use tree_nodes::{BlockTreeNodes, TreeNode, FIRST_STREAMED_LEVEL, FRONTIER_INTERVAL};
pub use tree_root::TreeRoot;
pub use tree_size::{TreeSize, TreeSizes};
pub use treestate::{CommitmentTreeBytes, Treestate};
