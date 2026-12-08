//! Header commitments as consensus fills them (every [`MockChain`](super::MockChain) block):
//! `hashFinalSaplingRoot`, then ZIP 221's `hashChainHistoryRoot`, then ZIP 244's
//! `hashBlockCommitments`
//!
//! - trees + history kept per block (a branch reads its own parent's)
//! - history = `zingod_consensus`'s node math over peaks alone (no stored tree)

use incrementalmerkletree::frontier::Frontier;
use orchard::tree::MerkleHashOrchard;
use zcash_primitives::transaction::{CompressedTransaction, TxVersion};
use zcash_protocol::consensus::{BlockHeight, BranchId, NetworkUpgrade, Parameters};
use zcash_protocol::local_consensus::LocalNetwork;
use zcash_protocol::ShieldedPool;
use zingod_consensus::commitments::{auth_data_root, block_commitments, LEGACY_AUTH_DIGEST};
use zingod_consensus::history::{root, Epoch, Node};
use zingod_primitives::types::{DecodedHeader, PerPool, Transaction, TreeRoot};

const DEPTH: u8 = 32;

/// Chain state one block's header commits to, as of that block
///
/// - `roots` rehashed only for a tree a block grew
#[derive(Debug, Clone)]
pub(super) struct Committed {
    sapling: Frontier<sapling_crypto::Node, DEPTH>,
    orchard: Frontier<MerkleHashOrchard, DEPTH>,
    ironwood: Frontier<MerkleHashOrchard, DEPTH>,
    roots: PerPool<TreeRoot>,
    history: Option<History>,
}

/// One upgrade's history tree: its peaks, leftmost first (`(leaves, node)`)
#[derive(Debug, Clone)]
struct History {
    epoch: Epoch,
    peaks: Vec<(u64, Node)>,
}

impl History {
    fn root(&self) -> [u8; 32] {
        let peaks = self.peaks.iter().map(|(_, node)| node.clone());
        root(peaks).expect("a history tree holds a leaf")
    }

    fn append(&mut self, leaf: Node) {
        self.peaks.push((1, leaf));
        while let [.., (left_leaves, left), (right_leaves, right)] = &self.peaks[..] {
            if left_leaves != right_leaves {
                break;
            }
            let merged = (left_leaves * 2, left.combine(right));
            self.peaks.truncate(self.peaks.len() - 2);
            self.peaks.push(merged);
        }
    }
}

impl Committed {
    /// Below genesis: empty trees, no history
    pub(super) fn empty() -> Self {
        let (sapling, orchard) = (Frontier::empty(), Frontier::<MerkleHashOrchard, DEPTH>::empty());
        let roots = PerPool {
            sapling: sapling_root(&sapling),
            orchard: TreeRoot(orchard.root().to_bytes()),
            ironwood: TreeRoot(orchard.root().to_bytes()),
        };
        Self { sapling, ironwood: orchard.clone(), orchard, roots, history: None }
    }

    /// This state + `transactions`' note commitments
    pub(super) fn appended(&self, transactions: &[Transaction]) -> Self {
        let mut after = self.clone();
        for tx in transactions {
            for leaf in tx.note_commitments(ShieldedPool::Sapling) {
                let node = Option::from(sapling_crypto::Node::from_bytes(leaf.0));
                assert!(after.sapling.append(node.expect("a canonical cmu")), "sapling tree full");
            }
            for (pool, tree) in [
                (ShieldedPool::Orchard, &mut after.orchard),
                (ShieldedPool::Ironwood, &mut after.ironwood),
            ] {
                for leaf in tx.note_commitments(pool) {
                    let node = Option::from(MerkleHashOrchard::from_bytes(&leaf.0));
                    assert!(tree.append(node.expect("a canonical cmx")), "{pool:?} tree full");
                }
            }
        }
        let grew = |pool| transactions.iter().any(|tx| tx.note_commitments(pool).next().is_some());
        if grew(ShieldedPool::Sapling) {
            after.roots.sapling = sapling_root(&after.sapling);
        }
        if grew(ShieldedPool::Orchard) {
            after.roots.orchard = TreeRoot(after.orchard.root().to_bytes());
        }
        if grew(ShieldedPool::Ironwood) {
            after.roots.ironwood = TreeRoot(after.ironwood.root().to_bytes());
        }
        after
    }

    /// Header field of the block at `height` whose transactions `self` (= parent +
    /// [`appended`](Self::appended)) already holds, over its parent's `history`
    ///
    /// - before Heartwood: the Sapling root after the block
    /// - from Heartwood: the parent's history root (zeros = no history tree below)
    /// - from NU5: `block_commitments` of that root + the block's `hashAuthDataRoot`
    pub(super) fn commitment(
        &self,
        upgrades: &LocalNetwork,
        height: BlockHeight,
        raw_transactions: &[&[u8]],
    ) -> [u8; 32] {
        if !upgrades.is_nu_active(NetworkUpgrade::Heartwood, height) {
            return self.roots.sapling.0;
        }
        let history_root = self.history.as_ref().map_or([0; 32], History::root);
        if !upgrades.is_nu_active(NetworkUpgrade::Nu5, height) {
            return history_root;
        }
        let digests = raw_transactions.iter().map(|raw| auth_digest(raw));
        block_commitments(&history_root, &auth_data_root(digests.collect()))
    }

    /// This state + `header`'s block as its history leaf (a fresh tree at each upgrade)
    pub(super) fn with_leaf(
        mut self,
        upgrades: &LocalNetwork,
        header: &DecodedHeader,
        transactions: &[Transaction],
    ) -> Self {
        let Some(epoch) = Epoch::at(upgrades, header.height) else {
            self.history = None;
            return self;
        };
        let mut history = match self.history.take().filter(|history| history.epoch == epoch) {
            Some(history) => history,
            None => History { epoch, peaks: Vec::new() },
        };
        history.append(epoch.leaf_node(header, transactions, &self.roots));
        self.history = Some(history);
        self
    }
}

fn sapling_root(tree: &Frontier<sapling_crypto::Node, DEPTH>) -> TreeRoot {
    TreeRoot(tree.root().to_bytes())
}

/// ZIP 244 auth digest of one minted transaction
fn auth_digest(raw: &[u8]) -> [u8; 32] {
    let tx = CompressedTransaction::read(raw, BranchId::Sprout).expect("minted bytes parse");
    match tx.version() {
        TxVersion::Sprout(_) | TxVersion::V3 | TxVersion::V4 => LEGACY_AUTH_DIGEST,
        _ => tx.auth_commitment().as_bytes().try_into().expect("32 bytes"),
    }
}
