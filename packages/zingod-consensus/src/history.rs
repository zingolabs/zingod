//! ZIP 221 chain history trees: one MMR per upgrade from Heartwood, each block a leaf
//!
//! - node math = zcash_history's (`combine`, `hash`, the encoding)

use primitive_types::U256;
use zcash_history::{NodeData, NodeDataV2, NodeDataV3, Version, V1, V2, V3};
use zcash_protocol::consensus::{
    BlockHeight, BranchId, NetworkUpgrade, Parameters, UPGRADES_IN_ORDER,
};
use zcash_protocol::local_consensus::LocalNetwork;
use zcash_protocol::ShieldedPool;
use zingod_primitives::types::{DecodedHeader, PerPool, Transaction, TreeRoot};

/// Upgrade whose history tree the block at a height is a leaf of (`start` = its first leaf)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Epoch {
    pub start: BlockHeight,
    branch: BranchId,
    format: Format,
}

/// Node format by upgrade: Heartwood + Canopy, NU5 to NU6.2, NU6.3 on
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    V1,
    V2,
    V3,
}

impl Epoch {
    /// `None` = below Heartwood (no history tree)
    pub fn at(schedule: &LocalNetwork, height: BlockHeight) -> Option<Self> {
        let active = |upgrade| schedule.is_nu_active(upgrade, height);
        if !active(NetworkUpgrade::Heartwood) {
            return None;
        }
        let upgrade = UPGRADES_IN_ORDER.iter().rev().copied().find(|&upgrade| active(upgrade));
        let upgrade = upgrade.expect("Heartwood active");
        let format = match () {
            _ if active(NetworkUpgrade::Nu6_3) => Format::V3,
            _ if active(NetworkUpgrade::Nu5) => Format::V2,
            _ => Format::V1,
        };
        Some(Self {
            start: schedule.activation_height(upgrade).expect("an active upgrade is scheduled"),
            branch: BranchId::for_height(schedule, height),
            format,
        })
    }

    /// Leaf index of the block at `height` (>= `start`)
    pub fn leaf(&self, height: BlockHeight) -> u64 {
        u64::from(u32::from(height) - u32::from(self.start))
    }

    /// Height of leaf `index`
    pub fn height(&self, index: u64) -> BlockHeight {
        self.start + u32::try_from(index).expect("a leaf index below 2^32")
    }

    /// Leaf of `header`'s block (`transactions` = its own, `roots` = each tree's after it)
    pub fn leaf_node(
        &self,
        header: &DecodedHeader,
        transactions: &[Transaction],
        roots: &PerPool<TreeRoot>,
    ) -> Node {
        let count = |pool: ShieldedPool| {
            let with = |tx: &&Transaction| match pool {
                ShieldedPool::Sapling => {
                    !tx.sapling.spends.is_empty() || !tx.sapling.outputs.is_empty()
                }
                ShieldedPool::Orchard => !tx.orchard.actions.is_empty(),
                ShieldedPool::Ironwood => !tx.ironwood.actions.is_empty(),
            };
            u64::try_from(transactions.iter().filter(with).count()).expect("usize = u64")
        };
        let height = u64::from(u32::from(header.height));
        let v1 = NodeData {
            consensus_branch_id: u32::from(self.branch),
            subtree_commitment: header.hash.0,
            start_time: header.time,
            end_time: header.time,
            start_target: header.bits.bits(),
            end_target: header.bits.bits(),
            start_sapling_root: roots.sapling.0,
            end_sapling_root: roots.sapling.0,
            subtree_total_work: U256::from(header.bits.work()),
            start_height: height,
            end_height: height,
            sapling_tx: count(ShieldedPool::Sapling),
        };
        if self.format == Format::V1 {
            return Node::V1(v1);
        }
        let v2 = NodeDataV2 {
            v1,
            start_orchard_root: roots.orchard.0,
            end_orchard_root: roots.orchard.0,
            orchard_tx: count(ShieldedPool::Orchard),
        };
        match self.format {
            Format::V3 => Node::V3(NodeDataV3 {
                v2,
                start_ironwood_root: roots.ironwood.0,
                end_ironwood_root: roots.ironwood.0,
                ironwood_tx: count(ShieldedPool::Ironwood),
            }),
            _ => Node::V2(v2),
        }
    }

    /// `bytes` ([`Node::to_bytes`]) → a node of this epoch's tree (`None` = not its encoding)
    pub fn decode(&self, bytes: &[u8]) -> Option<Node> {
        let branch = u32::from(self.branch);
        Some(match self.format {
            Format::V1 => Node::V1(V1::from_bytes(branch, bytes).ok()?),
            Format::V2 => Node::V2(V2::from_bytes(branch, bytes).ok()?),
            Format::V3 => Node::V3(V3::from_bytes(branch, bytes).ok()?),
        })
    }
}

/// One history tree node, in its epoch's format
#[derive(Debug, Clone)]
pub enum Node {
    V1(NodeData),
    V2(NodeDataV2),
    V3(NodeDataV3),
}

impl Node {
    /// Parent of `self` (left) + `right`
    pub fn combine(&self, right: &Self) -> Self {
        match (self, right) {
            (Self::V1(left), Self::V1(right)) => Self::V1(V1::combine(left, right)),
            (Self::V2(left), Self::V2(right)) => Self::V2(V2::combine(left, right)),
            (Self::V3(left), Self::V3(right)) => Self::V3(V3::combine(left, right)),
            _ => panic!("one history tree, one node format"),
        }
    }

    pub fn hash(&self) -> [u8; 32] {
        match self {
            Self::V1(node) => V1::hash(node),
            Self::V2(node) => V2::hash(node),
            Self::V3(node) => V3::hash(node),
        }
    }

    /// `nSubTreeTotalWork`
    pub fn work(&self) -> U256 {
        match self {
            Self::V1(node) => node.subtree_total_work,
            Self::V2(node) => node.v1.subtree_total_work,
            Self::V3(node) => node.v2.v1.subtree_total_work,
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        match self {
            Self::V1(node) => V1::to_bytes(node),
            Self::V2(node) => V2::to_bytes(node),
            Self::V3(node) => V3::to_bytes(node),
        }
    }
}

/// `hashChainHistoryRoot` of the tree with `peaks`, leftmost first (`None` = no leaf)
pub fn root(peaks: impl IntoIterator<Item = Node>) -> Option<[u8; 32]> {
    let root = peaks.into_iter().reduce(|root, peak| root.combine(&peak))?;
    Some(root.hash())
}

#[cfg(test)]
mod tests {
    use zcash_protocol::{BlockHash, TxId};
    use zingod_primitives::types::{
        BlockCommitments, CompactDifficulty, EquihashSolution, MerkleRoot, Nullifier, OrchardData,
        SaplingData, SaplingSpend, SproutData, TransparentData,
    };

    use super::*;

    /// Heartwood + Canopy at 2, NU5 at 4, NU6.3 at 6 (one epoch + node format each)
    #[test]
    fn epochs_follow_upgrades_and_a_leaf_carries_its_block_into_the_root() {
        let schedule = LocalNetwork::from_activation_heights(|upgrade| match upgrade {
            NetworkUpgrade::Overwinter | NetworkUpgrade::Sapling | NetworkUpgrade::Blossom => {
                Some(BlockHeight::from(0))
            }
            NetworkUpgrade::Heartwood | NetworkUpgrade::Canopy => Some(BlockHeight::from(2)),
            NetworkUpgrade::Nu5 => Some(BlockHeight::from(4)),
            NetworkUpgrade::Nu6_3 => Some(BlockHeight::from(6)),
            _ => None,
        });
        // height → (epoch start, leaf index)
        let epochs = [
            (1, None),
            (2, Some((2, 0))),
            (3, Some((2, 1))),
            (4, Some((4, 0))),
            (5, Some((4, 1))),
            (6, Some((6, 0))),
            (9, Some((6, 3))),
        ];
        for (height, expected) in epochs {
            let height = BlockHeight::from(height);
            let epoch = Epoch::at(&schedule, height);
            let found = epoch.map(|epoch| (u32::from(epoch.start), epoch.leaf(height)));
            assert_eq!(found, expected, "epoch at {height}");
            let back = epoch.map(|epoch| epoch.height(epoch.leaf(height)));
            assert_eq!(back, expected.map(|_| height), "leaf index back to {height}");
        }

        let bits = CompactDifficulty::try_from_bits(0x200f_0f0f).expect("regtest nBits");
        let header = DecodedHeader {
            hash: BlockHash([0xaa; 32]),
            version: 4,
            prev_hash: BlockHash([0xbb; 32]),
            height: BlockHeight::from(7),
            time: 1_700_000_000,
            merkle_root: MerkleRoot([0; 32]),
            block_commitments: BlockCommitments([0; 32]),
            bits,
            nonce: [0; 32],
            solution: EquihashSolution::Regtest([0; 36]),
        };
        let spends = SaplingData {
            spends: vec![SaplingSpend { nullifier: Nullifier([1; 32]) }],
            ..SaplingData::default()
        };
        let transactions = [
            Transaction {
                txid: TxId::from_bytes([1; 32]),
                transparent: TransparentData::default(),
                sprout: SproutData::default(),
                sapling: SaplingData::default(),
                orchard: OrchardData::default(),
                ironwood: OrchardData::default(),
            },
            Transaction {
                txid: TxId::from_bytes([2; 32]),
                transparent: TransparentData::default(),
                sprout: SproutData::default(),
                sapling: spends,
                orchard: OrchardData::default(),
                ironwood: OrchardData::default(),
            },
        ];
        let roots = PerPool {
            sapling: TreeRoot([3; 32]),
            orchard: TreeRoot([4; 32]),
            ironwood: TreeRoot([5; 32]),
        };
        let epoch = Epoch::at(&schedule, header.height).expect("NU6.3 active at 7");
        let leaf = epoch.leaf_node(&header, &transactions, &roots);
        let expected = Node::V3(NodeDataV3 {
            v2: NodeDataV2 {
                v1: NodeData {
                    consensus_branch_id: u32::from(BranchId::Nu6_3),
                    subtree_commitment: [0xaa; 32],
                    start_time: 1_700_000_000,
                    end_time: 1_700_000_000,
                    start_target: 0x200f_0f0f,
                    end_target: 0x200f_0f0f,
                    start_sapling_root: [3; 32],
                    end_sapling_root: [3; 32],
                    subtree_total_work: U256::from(bits.work()),
                    start_height: 7,
                    end_height: 7,
                    sapling_tx: 1,
                },
                start_orchard_root: [4; 32],
                end_orchard_root: [4; 32],
                orchard_tx: 0,
            },
            start_ironwood_root: [5; 32],
            end_ironwood_root: [5; 32],
            ironwood_tx: 0,
        });
        assert_eq!(leaf.to_bytes(), expected.to_bytes(), "leaf of block 7");
        let decoded = epoch.decode(&leaf.to_bytes()).expect("its own encoding");
        assert_eq!(decoded.to_bytes(), leaf.to_bytes(), "decode of a leaf's encoding");
        assert!(epoch.decode(&[]).is_none(), "no bytes = no node");

        let pair = leaf.combine(&leaf);
        assert_eq!(root([]), None, "no peak");
        assert_eq!(root([leaf.clone()]), Some(leaf.hash()), "one peak = the root node");
        assert_eq!(
            root([pair.clone(), leaf.clone()]),
            Some(pair.combine(&leaf).hash()),
            "two peaks: left then right"
        );
        assert_ne!(root([pair.clone(), leaf.clone()]), root([leaf.clone(), pair.clone()]));
        assert_eq!(pair.combine(&leaf).work(), leaf.work() * 3, "work of three leaves");
    }
}
