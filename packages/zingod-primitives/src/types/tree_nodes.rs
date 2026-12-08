//! Note commitment tree nodes one block completes: tree-state → compact-block-v2

use zcash_protocol::consensus::BlockHeight;
use zcash_protocol::BlockHash;

use super::{Block, PerPool, TreeRoot, TreeSizes};

/// Lowest level a block's completed nodes carry (light client protocol v2 `tree_nodes`)
pub const FIRST_STREAMED_LEVEL: u8 = 8;

/// `frontier` carried at heights that are multiples of this (light client protocol v2 segment)
pub const FRONTIER_INTERVAL: u32 = 1024;

/// One tree node, serialized as a commitment tree hash
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TreeNode(pub [u8; 32]);

/// Nodes the block `hash` names completes per pool, and the tree before it at a
/// [`FRONTIER_INTERVAL`] multiple
///
/// - `sizes`: after the block
/// - `completed`: levels [`FIRST_STREAMED_LEVEL`]..32, ordered by level then index
/// - `frontier`: node (ℓ, ⌊s / 2^ℓ⌋ − 1) per set bit ℓ of the size s before the block, ascending ℓ
/// - `roots`: each tree's root after the block (`None` = not asked for: verification off)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockTreeNodes {
    pub height: BlockHeight,
    pub hash: BlockHash,
    pub sizes: TreeSizes,
    pub completed: PerPool<Vec<TreeNode>>,
    pub frontier: Option<PerPool<Vec<TreeNode>>>,
    pub roots: Option<PerPool<TreeRoot>>,
}

impl BlockTreeNodes {
    /// Bytes held in memory: inline + the node vectors' capacity
    pub fn footprint(&self) -> usize {
        let nodes = |pool: &PerPool<Vec<TreeNode>>| {
            [&pool.sapling, &pool.orchard, &pool.ironwood].iter().map(|v| v.capacity()).sum()
        };
        let held: usize = nodes(&self.completed) + self.frontier.as_ref().map_or(0, nodes);
        size_of::<Self>() + size_of::<TreeNode>() * held
    }

    pub fn belongs_to(&self, block: &Block) -> bool {
        self.hash == block.header().hash
    }

    /// `height` carries a frontier
    pub fn frontier_due(height: BlockHeight) -> bool {
        u32::from(height).is_multiple_of(FRONTIER_INTERVAL)
    }
}
