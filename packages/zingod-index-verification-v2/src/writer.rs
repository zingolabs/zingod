//! verification_v2 writer: the finalized stream → one [`fold`] per block → its store
//!
//! - input: one [`BlockTreeNodes`] off tree-state's sink per step (its `roots`), held heights
//!   included

use std::time::{Duration, Instant};

use zcash_protocol::consensus::{BlockHeight, NetworkUpgrade, Parameters};
use zcash_protocol::local_consensus::LocalNetwork;
use zingod_consensus::commitments::block_commitments;
use zingod_consensus::history::Epoch;
use zingod_index_compact_block_v2::transparent_filter;
use zingod_persistence::{BlockChanges, SequenceRead, Store};
use zingod_primitives::types::{Block, BlockTreeNodes, PerPool, TreeRoot};
use zingod_sync::IndexKind;
use zingod_sync::{
    apply, assert_next, blocking, commit, held, ran, IndexHandle, IndexPublisher, Step,
    Subscription,
};

use crate::history::encode_record;
use crate::{
    encode_block_auth, filter_header, VerificationReader, AUTH, AUTH_DATA_ROOTS, FILTER_HEADERS,
    HISTORY,
};

const NAME: &str = IndexKind::VerificationV2.name();

/// The header's commitment field != what this index derives for it: nothing it would serve
/// for the block verifies
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("block {height}: header commits to {header}, the indexed chain to {derived}")]
pub struct FoldError {
    height: BlockHeight,
    header: Hex,
    derived: Hex,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Hex([u8; 32]);

impl std::fmt::Display for Hex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

pub struct VerificationIndexWriter<S: Store> {
    store: S,
    schedule: LocalNetwork,
    publisher: IndexPublisher<S::View>,
}

impl<S: Store<View: SequenceRead>> VerificationIndexWriter<S> {
    pub fn new(store: S, schedule: LocalNetwork) -> Self {
        zingod_sync::assert_dense(&store.durable(), AUTH);
        let publisher = IndexPublisher::new(&store);
        Self { store, schedule, publisher }
    }

    pub fn handle(&self) -> IndexHandle<S::View> {
        self.publisher.handle()
    }

    /// Follows `blocks` + `nodes` (tree-state's, `roots` set) through their `Shutdown` (a failure
    /// panics)
    ///
    /// - commits after the finalized tip + at `Shutdown` (a full buffer commits on its own)
    pub async fn run(
        self,
        mut blocks: Subscription<Block>,
        mut nodes: Subscription<BlockTreeNodes>,
    ) {
        let Self { mut store, schedule, publisher } = self;
        while let Some(run) = blocks.next_run().await {
            let started = Instant::now();
            let mut inputs = Vec::with_capacity(run.blocks.len());
            for block in &run.blocks {
                let height = block.header().height;
                let Step::Apply(item) = nodes.next().await else {
                    panic!("{NAME}: tree nodes ended before block {height}");
                };
                assert!(item.belongs_to(block), "{NAME}: tree nodes at {height} for another block");
                inputs.push(item);
            }
            let write;
            (store, write) = blocking(move || {
                let mut write = Duration::ZERO;
                for (block, nodes) in run.blocks.iter().zip(&inputs) {
                    if !held(&store, block) {
                        let mut changes = store.changes(block.block_ref());
                        let parent = VerificationReader::new(store.applied());
                        let folded = fold(&parent, &schedule, block, nodes, &mut changes);
                        folded.unwrap_or_else(|error| panic!("{NAME} index: {error}"));
                        write += apply(&mut store, changes);
                    }
                }
                if run.ends_at_finalized_tip {
                    write += commit(&mut store);
                }
                (store, write)
            })
            .await;
            publisher.publish(&store);
            ran(&store, started, write);
        }
        store = blocking(move || {
            commit(&mut store);
            store
        })
        .await;
        publisher.publish(&store);
        let ended = matches!(nodes.next().await, Step::Shutdown);
        assert!(ended, "{NAME}: tree nodes past the last block");
    }
}

/// `block` + tree-state's `nodes` (its `roots`) onto `parent`: its record in every table
///
/// - `Err` = the header's commitment field is not the one derived (checked from Sapling on:
///   `hashFinalSaplingRoot`, then ZIP 221's root, then ZIP 244's `hashBlockCommitments`)
/// - panics: `block` not decoded from consensus bytes (no [`Block::auth`]), `nodes` without roots
pub fn fold<V: SequenceRead>(
    parent: &VerificationReader<V>,
    schedule: &LocalNetwork,
    block: &Block,
    nodes: &BlockTreeNodes,
    out: &mut BlockChanges,
) -> Result<(), FoldError> {
    assert_next(out, parent.view().tip(), block);
    let height = block.header().height;
    assert!(nodes.belongs_to(block), "{height} folded with another block's tree nodes");
    let auth = block.auth().unwrap_or_else(|| panic!("{NAME}: block {height} carries no auth"));
    let roots = nodes.roots.as_ref();
    let roots = roots.unwrap_or_else(|| panic!("{NAME}: tree nodes at {height} carry no roots"));
    committed(parent, schedule, block, roots, &auth.auth_data_root)?;

    out.sequence(AUTH).append(&encode_block_auth(block, auth));
    let previous = parent.previous_filter_header(height);
    out.sequence(FILTER_HEADERS).append(&filter_header(&transparent_filter(block), &previous));
    out.sequence(AUTH_DATA_ROOTS).append(&auth.auth_data_root);
    let history = Epoch::at(schedule, height).map_or_else(Vec::new, |epoch| {
        let index = epoch.leaf(height);
        let mut completed = vec![epoch.leaf_node(block.header(), block.transactions(), roots)];
        // level ℓ + 1 completes while bit ℓ of the leaf index is set (its left sibling held)
        for level in (0..u64::BITS).take_while(|level| (index >> level) & 1 == 1) {
            let left = parent.node(&epoch, level, index - (1 << level));
            let right = completed.last().expect("the leaf at least");
            completed.push(left.combine(right));
        }
        encode_record(&completed)
    });
    out.sequence(HISTORY).append(&history);
    Ok(())
}

/// The header's commitment field vs the one this index derives (unchecked below Sapling)
fn committed<V: SequenceRead>(
    parent: &VerificationReader<V>,
    schedule: &LocalNetwork,
    block: &Block,
    roots: &PerPool<TreeRoot>,
    auth_data_root: &[u8; 32],
) -> Result<(), FoldError> {
    let header = block.header();
    let active = |upgrade| schedule.is_nu_active(upgrade, header.height);
    if !active(NetworkUpgrade::Sapling) {
        return Ok(());
    }
    let derived = if !active(NetworkUpgrade::Heartwood) {
        roots.sapling.0
    } else {
        let history_root = parent.history_root(schedule, header.height).unwrap_or([0; 32]);
        match active(NetworkUpgrade::Nu5) {
            false => history_root,
            true => block_commitments(&history_root, auth_data_root),
        }
    };
    match derived == header.block_commitments.0 {
        true => Ok(()),
        false => Err(FoldError {
            height: header.height,
            header: Hex(header.block_commitments.0),
            derived: Hex(derived),
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use zcash_protocol::consensus::{NetworkType, NetworkUpgrade};
    use zingod_index_tree_state::TreeStateReader;
    use zingod_persistence::fs::SimFs;
    use zingod_primitives::types::TreeRoot;
    use zingod_source::testing::{h, MockChain};
    use zingod_sync::testing::open;

    use super::*;

    /// Heartwood + Canopy at 2, every later upgrade unscheduled; nine blocks of Sapling outputs
    /// folded over tree-state's own roots:
    /// - each fold `Ok` = the header's ZIP 221 field is the root derived off the stored nodes
    ///   (zeros at Heartwood's first block); below Heartwood the fold checked the Sapling root
    /// - genesis folded with another Sapling root = refused naming its height + both roots
    #[test]
    fn stored_history_nodes_give_each_headers_root_and_a_foreign_root_is_refused() {
        let upgrades = LocalNetwork::from_activation_heights(|upgrade| match upgrade {
            NetworkUpgrade::Overwinter | NetworkUpgrade::Sapling | NetworkUpgrade::Blossom => {
                Some(h(0))
            }
            NetworkUpgrade::Heartwood | NetworkUpgrade::Canopy => Some(h(2)),
            _ => None,
        });
        let mut chain = MockChain::regtest().upgrades(upgrades);
        for leaf in 1..=9u32 {
            chain.mine(|b| b.tx(|t| t.sapling_output(leaf)));
        }
        let schedule = chain.schedule().upgrades;
        let fs = SimFs::new();
        let tree_schema = zingod_index_tree_state::schema(NetworkType::Regtest);
        let mut trees = open(&fs, &tree_schema, NonZeroUsize::MAX);
        let mut store = open(&fs, &crate::schema(NetworkType::Regtest), NonZeroUsize::MAX);
        let blocks = chain.blocks(chain.tip());
        let mut inputs = Vec::new();
        for block in &blocks {
            let mut out = trees.changes(block.block_ref());
            let parent = TreeStateReader::new(trees.applied());
            zingod_index_tree_state::fold(&parent, block, &mut out).expect("canonical");
            trees.apply(out);
            let held = TreeStateReader::new(trees.applied());
            let mut nodes = held.block_tree_nodes(block);
            nodes.roots = Some(held.tree_roots(nodes.height, None).1);

            let mut out = store.changes(block.block_ref());
            let parent = VerificationReader::new(store.applied());
            fold(&parent, &schedule, block, &nodes, &mut out).expect("its own header's commitment");
            store.apply(out);
            inputs.push(nodes);
        }

        assert_eq!(blocks[2].header().block_commitments.0, [0; 32], "Heartwood's first: no tree");

        let genesis = &blocks[0];
        let roots = inputs[0].roots.map(|roots| PerPool { sapling: TreeRoot([7; 32]), ..roots });
        let foreign = BlockTreeNodes { roots, ..inputs[0].clone() };
        let fresh = open(&SimFs::new(), &crate::schema(NetworkType::Regtest), NonZeroUsize::MAX);
        let mut out = fresh.changes(genesis.block_ref());
        let parent = VerificationReader::new(fresh.applied());
        let refused = fold(&parent, &schedule, genesis, &foreign, &mut out);
        let expected = FoldError {
            height: h(0),
            header: Hex(genesis.header().block_commitments.0),
            derived: Hex([7; 32]),
        };
        assert_eq!(refused, Err(expected), "genesis under another Sapling root");
    }
}
