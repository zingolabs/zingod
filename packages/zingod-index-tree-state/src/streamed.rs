//! compact-block-v2's input: each block's [`BlockTreeNodes`]
//!
//! - fresh block: off its fold's own delta (`BlockChanges::appends`, no second hashing)
//! - held block: read back off the level tables (levels 8..=31 retain every index)

use std::slice;

use incrementalmerkletree::{Address, Hashable};
use zcash_primitives::merkle_tree::HashSer;
use zcash_protocol::consensus::BlockHeight;
use zcash_protocol::ShieldedPool;
use zingod_persistence::{BlockChanges, SequenceRead};
use zingod_primitives::types::{
    Block, BlockTreeNodes, PerPool, TreeNode, TreeRoot, TreeSizes, FIRST_STREAMED_LEVEL,
};

use crate::{
    nodes::{self, slot, MERKLE_DEPTH, NODE},
    tables::level_table,
    writer::fold,
    FoldError, TreeStateReader,
};

/// [`fold`] + the nodes `block` completes
pub fn fold_with_nodes<V: SequenceRead>(
    parent: &TreeStateReader<V>,
    block: &Block,
    out: &mut BlockChanges,
) -> Result<BlockTreeNodes, FoldError> {
    fold(parent, block, out)?;
    let mut nodes = folded_nodes(parent, &[block], slice::from_ref(out));
    Ok(nodes.pop().expect("one block in, one block's nodes out"))
}

/// `blocks`' nodes, block `i`'s off `out[i]` (the run's deltas onto `parent`, not yet applied)
///
/// - frontier node: the run's earlier deltas, else `parent`'s tables
pub(crate) fn folded_nodes<V: SequenceRead>(
    parent: &TreeStateReader<V>,
    blocks: &[&Block],
    out: &[BlockChanges],
) -> Vec<BlockTreeNodes> {
    let mut sizes = parent.tip_sizes();
    let mut nodes = Vec::with_capacity(blocks.len());
    for (at, (block, changes)) in blocks.iter().zip(out).enumerate() {
        let (before, after) = (sizes, sizes.advance(block));
        let completed = PerPool::from_fn(|pool| {
            let levels = FIRST_STREAMED_LEVEL..MERKLE_DEPTH;
            let appended = levels.flat_map(|level| changes.appends(level_table(pool, level)));
            let completed: Vec<TreeNode> = appended.map(tree_node).collect();
            let expected = completed_count(size(before, pool), size(after, pool));
            assert_eq!(completed.len(), expected, "tree_state: {pool:?} nodes completed at {at}");
            completed
        });
        let in_run = |pool, addr| {
            let (level, index) = slot(addr).expect("frontier node = leaf or even index: retained");
            let table = level_table(pool, level);
            let earlier = index.checked_sub(parent.len(table)).map(|offset| {
                let mut appended = out[..at].iter().flat_map(|changes| changes.appends(table));
                appended.nth(usize::try_from(offset).expect("run appends fit usize"))
            });
            match earlier {
                None => parent.held_node(pool, addr),
                Some(node) => tree_node(node.expect("frontier node appended earlier in the run")),
            }
        };
        let header = block.header();
        let frontier = frontier_due(header.height, before, in_run);
        nodes.push(BlockTreeNodes {
            height: header.height,
            hash: header.hash,
            sizes: after,
            completed,
            frontier,
            roots: None,
        });
        sizes = after;
    }
    nodes
}

impl<V: SequenceRead> TreeStateReader<V> {
    /// Held `block`'s nodes, read back (no hashing)
    ///
    /// - panics: `block` not held (above the tip, or another block at its height)
    pub fn block_tree_nodes(&self, block: &Block) -> BlockTreeNodes {
        let header = block.header();
        let height = header.height;
        let after = self.height_record(height);
        let after = after.unwrap_or_else(|| panic!("tree_state: no record at held {height}"));
        assert_eq!(after.hash, header.hash, "tree_state: record at {height} = the held block's");
        let before = match u32::from(height).checked_sub(1) {
            None => TreeSizes::ZERO,
            Some(parent) => {
                let record = self.height_record(BlockHeight::from(parent));
                record.unwrap_or_else(|| panic!("tree_state: no record below held {height}")).sizes
            }
        };
        let completed = PerPool::from_fn(|pool| {
            let (from, through) = (size(before, pool), size(after.sizes, pool));
            let levels = FIRST_STREAMED_LEVEL..MERKLE_DEPTH;
            let addrs = levels.flat_map(|level| {
                ((from >> level)..(through >> level)).map(move |index| address(level, index))
            });
            addrs.map(|addr| self.held_node(pool, addr)).collect()
        });
        let frontier = frontier_due(height, before, |pool, addr| self.held_node(pool, addr));
        BlockTreeNodes {
            height,
            hash: header.hash,
            sizes: after.sizes,
            completed,
            frontier,
            roots: None,
        }
    }

    /// Each tree's root after held `at`, a tree of `known`'s size taking `known`'s root (hashing
    /// only where a block appended)
    ///
    /// - panics: `at` not held, or stored nodes not rebuilding a frontier (corrupt)
    pub fn tree_roots(
        &self,
        at: BlockHeight,
        known: Option<&(TreeSizes, PerPool<TreeRoot>)>,
    ) -> (TreeSizes, PerPool<TreeRoot>) {
        let record = self.height_record(at);
        let sizes = record.unwrap_or_else(|| panic!("tree_state: no record at held {at}")).sizes;
        let roots = PerPool::from_fn(|pool| {
            if let Some((_, roots)) = known.filter(|(known, _)| known.get(pool) == sizes.get(pool))
            {
                return *roots.get(pool);
            }
            let size = size(sizes, pool);
            let root = match pool {
                ShieldedPool::Sapling => self.root::<sapling_crypto::Node>(pool, size),
                ShieldedPool::Orchard | ShieldedPool::Ironwood => {
                    self.root::<orchard::tree::MerkleHashOrchard>(pool, size)
                }
            };
            TreeRoot(root.unwrap_or_else(|| {
                panic!("tree_state: stored nodes rebuild the {pool:?} frontier at {at}")
            }))
        });
        (sizes, roots)
    }

    /// `pool`'s root at tree size `size` (`None` = corrupt)
    fn root<H: Hashable + HashSer + Clone>(
        &self,
        pool: ShieldedPool,
        size: u64,
    ) -> Option<[u8; NODE]> {
        Some(nodes::encode(&self.frontier::<H>(pool, size)?.root()))
    }

    /// `addr`'s stored bytes (panics: not retained or not held = corrupt)
    fn held_node(&self, pool: ShieldedPool, addr: Address) -> TreeNode {
        let (level, index) = slot(addr).unwrap_or_else(|| panic!("tree_state: {addr:?} retained"));
        let record = self.view().sequence(level_table(pool, level)).record(index);
        tree_node(&record.unwrap_or_else(|| panic!("tree_state: {pool:?} {addr:?} held")))
    }
}

/// Tree before a [`BlockTreeNodes::frontier_due`] block: node (ℓ, ⌊s / 2^ℓ⌋ − 1) per set bit ℓ of
/// its size s, ascending ℓ, each off `node`
fn frontier_due(
    height: BlockHeight,
    before: TreeSizes,
    node: impl Fn(ShieldedPool, Address) -> TreeNode,
) -> Option<PerPool<Vec<TreeNode>>> {
    let frontier = |pool| {
        let s = size(before, pool);
        let set = (0..MERKLE_DEPTH).filter(|&level| (s >> level) & 1 == 1);
        set.map(|level| node(pool, address(level, (s >> level) - 1))).collect()
    };
    BlockTreeNodes::frontier_due(height).then(|| PerPool::from_fn(frontier))
}

/// Nodes at levels >= [`FIRST_STREAMED_LEVEL`] a tree growing `from` → `through` leaves completes
fn completed_count(from: u64, through: u64) -> usize {
    let levels = FIRST_STREAMED_LEVEL..MERKLE_DEPTH;
    let count: u64 = levels.map(|level| (through >> level) - (from >> level)).sum();
    usize::try_from(count).expect("a block's nodes fit usize")
}

fn address(level: u8, index: u64) -> Address {
    Address::from_parts(level.into(), index)
}

fn size(sizes: TreeSizes, pool: ShieldedPool) -> u64 {
    u64::from(sizes.get(pool).get())
}

fn tree_node(bytes: &[u8]) -> TreeNode {
    TreeNode(bytes.try_into().expect("level tables hold NODE-byte records"))
}

const _: () = assert!(NODE == size_of::<TreeNode>());

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, sync::Arc};

    use incrementalmerkletree::{Hashable, Level};
    use orchard::tree::MerkleHashOrchard;
    use zcash_primitives::merkle_tree::HashSer;
    use zcash_protocol::consensus::NetworkType;
    use zingod_persistence::{fs::SimFs, Schema, Store};
    use zingod_primitives::types::NoteCommitment;
    use zingod_source::testing::MockChain;
    use zingod_sync::testing::open;

    use super::*;
    use crate::{nodes, writer::fold_run};

    const SCHEMA: Schema = crate::schema(NetworkType::Regtest);

    /// Oracle: each pool's whole tree level by level (real node hashes)
    ///
    /// - completed: levels >= 8 under the block holding their last leaf, level then index
    /// - frontier at a due height: node (ℓ, ⌊s / 2^ℓ⌋ − 1) per set bit of the size s before it
    fn naive_tree_nodes(blocks: &[Arc<Block>]) -> Vec<BlockTreeNodes> {
        fn levels<H: Hashable + HashSer>(leaves: Vec<NoteCommitment>) -> Vec<Vec<[u8; NODE]>> {
            let decode = |leaf: NoteCommitment| nodes::decode::<H>(&leaf.0).expect("canonical");
            let mut level: Vec<H> = leaves.into_iter().map(decode).collect();
            let mut out = Vec::new();
            for at in 0..MERKLE_DEPTH {
                out.push(level.iter().map(nodes::encode).collect());
                let pairs = level.chunks_exact(2);
                level = pairs.map(|pair| H::combine(Level::from(at), &pair[0], &pair[1])).collect();
            }
            out
        }
        let leaves = |pool| -> Vec<NoteCommitment> {
            let txs = blocks.iter().flat_map(|block| block.transactions());
            txs.flat_map(|tx| tx.note_commitments(pool)).collect()
        };
        let tree = PerPool::from_fn(|pool| match pool {
            ShieldedPool::Sapling => levels::<sapling_crypto::Node>(leaves(pool)),
            _ => levels::<MerkleHashOrchard>(leaves(pool)),
        });
        let mut sizes = TreeSizes::ZERO;
        let mut out = Vec::new();
        for block in blocks {
            let header = block.header();
            let before = sizes.map(|size| u64::from(size.get()));
            sizes = sizes.advance(block);
            let after = sizes.map(|size| u64::from(size.get()));
            let completed = PerPool::from_fn(|pool| {
                let (from, through, levels) = (*before.get(pool), *after.get(pool), tree.get(pool));
                let streamed = (FIRST_STREAMED_LEVEL..MERKLE_DEPTH).flat_map(|level| {
                    let indices = (from >> level)..(through >> level);
                    let level = &levels[usize::from(level)];
                    indices.map(|index| TreeNode(level[usize::try_from(index).expect("usize")]))
                });
                streamed.collect()
            });
            let frontier = BlockTreeNodes::frontier_due(header.height).then(|| {
                PerPool::from_fn(|pool| {
                    let (size, levels) = (*before.get(pool), tree.get(pool));
                    let set = (0..MERKLE_DEPTH).filter(|&level| (size >> level) & 1 == 1);
                    let node = |level: u8| {
                        let index = usize::try_from((size >> level) - 1).expect("usize");
                        TreeNode(levels[usize::from(level)][index])
                    };
                    set.map(node).collect()
                })
            });
            let (height, hash) = (header.height, header.hash);
            out.push(BlockTreeNodes { height, hash, sizes, completed, frontier, roots: None });
        }
        out
    }

    /// Sapling past 2^9 leaves, Ironwood past 2^8, Orchard below (none streamed), 1024 + 1 blocks (a frontier at 1024 over a non-empty tree),
    /// folded one by one, in runs of 3, one run across 1024, and as a single run
    ///
    /// - every split's nodes off its deltas = the naive tree's, block by block
    /// - each held block's nodes read back off the tables = the same
    /// - [`fold_with_nodes`] block by block = the same
    #[test]
    fn every_split_streams_the_naive_trees_completed_nodes_and_segment_frontiers() {
        let mut mock = MockChain::regtest();
        let mut leaf = 0u32;
        for block in 0..12u32 {
            let (sapling, orchard, ironwood) =
                (block % 7 * 20, (block * 3) % 5 + 1, block % 3 * 24);
            mock.mine(|b| {
                b.tx(|mut t| {
                    for _ in 0..sapling {
                        (t, leaf) = (t.sapling_output(leaf), leaf + 1);
                    }
                    for _ in 0..orchard {
                        (t, leaf) = (t.orchard_action(leaf, leaf), leaf + 1);
                    }
                    for _ in 0..ironwood {
                        (t, leaf) = (t.ironwood_action(leaf, leaf), leaf + 1);
                    }
                    t
                })
            });
        }
        mock.mine_empty(1024 - 13);
        let (first, second) = (leaf, leaf + 1);
        mock.mine(|b| b.tx(|t| t.sapling_output(first).orchard_action(first, first)));
        mock.mine(|b| b.tx(|t| t.sapling_output(second).ironwood_action(second, second)));
        let chain = mock.blocks(mock.tip());
        assert_eq!(chain.len(), 1026, "genesis..=1025");
        let naive = naive_tree_nodes(&chain);
        let streamed = PerPool::from_fn(|pool| {
            naive.iter().map(|nodes| nodes.completed.get(pool).len()).sum::<usize>()
        });
        let levels = PerPool { sapling: 3, orchard: 0, ironwood: 1 };
        assert_eq!(streamed, levels, "fixture: sapling reaches level 9, ironwood level 8");
        let due = naive[1024].frontier.as_ref().map(|frontier| frontier.sapling.len());
        assert!(due > Some(1), "fixture: a multi-node frontier at 1024");

        #[rustfmt::skip]
        let splits: [(&str, &dyn Fn(usize) -> bool); 4] = [
            // (name, a run ends after block `at`)
            ("one by one",       &|_| true),
            ("runs of 3",        &|at| at % 3 == 2),
            ("run across 1024",  &|at| at != 1023 && at != 1024),
            ("single run",       &|_| false),
        ];
        for (name, ends_run) in splits {
            let mut store = open(&SimFs::new(), &SCHEMA, NonZeroUsize::MAX);
            let (mut streamed, mut run) = (Vec::new(), Vec::new());
            for (at, block) in chain.iter().enumerate() {
                run.push(&**block);
                if !ends_run(at) && at + 1 < chain.len() {
                    continue;
                }
                let mut out: Vec<BlockChanges> =
                    run.iter().map(|b| store.changes(b.block_ref())).collect();
                let parent = TreeStateReader::new(store.applied());
                let blocks = std::mem::take(&mut run);
                fold_run(&parent, &blocks, &mut out).expect("folds");
                streamed.extend(folded_nodes(&parent, &blocks, &out));
                out.into_iter().for_each(|changes| store.apply(changes));
            }
            let held = TreeStateReader::new(store.applied());
            assert_eq!(streamed.len(), chain.len(), "{name}: one per block");
            for (at, (block, naive)) in chain.iter().zip(&naive).enumerate() {
                assert_eq!(streamed[at], *naive, "{name}: block {at} off its delta");
                assert_eq!(held.block_tree_nodes(block), *naive, "{name}: block {at} read back");
            }
        }

        let mut store = open(&SimFs::new(), &SCHEMA, NonZeroUsize::MAX);
        for (at, (block, naive)) in chain.iter().zip(&naive).enumerate() {
            let mut out = store.changes(block.block_ref());
            let parent = TreeStateReader::new(store.applied());
            let nodes = fold_with_nodes(&parent, block, &mut out).expect("folds");
            assert_eq!(nodes, *naive, "fold_with_nodes: block {at}");
            store.apply(out);
        }
    }
}
