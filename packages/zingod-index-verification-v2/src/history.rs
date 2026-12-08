//! ZIP 221 chain history trees on disk: each node stored under the block that completes it
//!
//! - `HISTORY` record of height `h` = each node whose last leaf is block `h`, level 0 (the leaf)
//!   up: `u16` length + zcash_history's node encoding, back to back (empty below Heartwood)
//! - nodes, epochs, roots = `zingod_consensus::history`

use zcash_protocol::consensus::BlockHeight;
use zingod_consensus::history::Node;

/// `nodes` (level 0 up) → one `HISTORY` record
pub(crate) fn encode_record(nodes: &[Node]) -> Vec<u8> {
    let mut record = Vec::new();
    for node in nodes {
        let bytes = node.to_bytes();
        let len = u16::try_from(bytes.len()).expect("a node encoding below 64 KiB");
        record.extend_from_slice(&len.to_le_bytes());
        record.extend_from_slice(&bytes);
    }
    record
}

/// A `HISTORY` record's node at `level` (`None` = the record holds no such level)
pub(crate) fn record_node(mut record: &[u8], level: u32) -> Option<&[u8]> {
    for at in 0..=level {
        let (len, rest) = record.split_first_chunk::<2>()?;
        let (node, rest) = rest.split_at_checked(usize::from(u16::from_le_bytes(*len)))?;
        if at == level {
            return Some(node);
        }
        record = rest;
    }
    None
}

/// Peaks of a tree of `leaves` leaves, leftmost first: `(level, last leaf index)`
pub(crate) fn peaks(leaves: u64) -> impl Iterator<Item = (u32, u64)> {
    let levels = (0..u64::BITS).rev().filter(move |level| (leaves >> level) & 1 == 1);
    levels.map(move |level| (level, (leaves >> level << level) - 1))
}

/// Siblings from leaf `index` up to its peak in a tree of `leaves` leaves: `(level, last leaf
/// index)`, bottom first
pub(crate) fn path(index: u64, leaves: u64) -> impl Iterator<Item = (u32, u64)> {
    let complete = move |level: &u32| ((index >> (level + 1)) + 1) << (level + 1) <= leaves;
    (0..u64::BITS - 1).take_while(complete).map(move |level| {
        let sibling = (index >> level) ^ 1;
        (level, ((sibling + 1) << level) - 1)
    })
}

/// What `GetHistoryProof` answers: the tree the block at the tip commits to, proven for each leaf
///
/// - `nodes` = every sibling on a leaf's path to its peak, once, by level then leaf index
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryProof {
    pub tip_header: Vec<u8>,
    pub auth_data_root: Option<[u8; 32]>,
    pub peaks: Vec<Vec<u8>>,
    pub leaves: Vec<LeafProof>,
    pub nodes: Vec<Vec<u8>>,
}

/// One leaf: its block's header + node, its block's `hashAuthDataRoot` from NU5
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafProof {
    pub height: BlockHeight,
    pub header: Vec<u8>,
    pub node: Vec<u8>,
    pub auth_data_root: Option<[u8; 32]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ProofError {
    #[error("the block at {tip} commits to no history tree")]
    NoTree { tip: BlockHeight },
    #[error("block {leaf} is no leaf of the tree the block at {tip} commits to ({first}..{tip})")]
    NotALeaf { leaf: BlockHeight, tip: BlockHeight, first: BlockHeight },
    #[error("a work point at or past the total work of the tree the block at {tip} commits to")]
    PastTotalWork { tip: BlockHeight },
}
