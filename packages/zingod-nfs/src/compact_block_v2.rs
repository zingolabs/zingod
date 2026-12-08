//! compact-block-v2's wiring (feature `lcp-v2`): its inputs, writer, fold, reader
//!
//! - inputs: utxo-set's fees + tree-state's nodes (sink off = tree-state collects none)

use std::num::NonZeroUsize;

use zingod_index_compact_block_v2::{CompactBlockV2IndexWriter, CompactBlockV2Reader};
use zingod_index_tree_state::TreeStateReader;
use zingod_persistence::{BlockChanges, MapRead, OverlayView, SequenceRead, Store};
use zingod_primitives::types::{Block, BlockFees, BlockTreeNodes};
use zingod_sync::{FeeSink, IndexHandle, IndexKind, Subscription, TreeNodeSink};

use crate::indexes::{boxed, FeeWiring, FoldError, WriterRun};
use crate::per_index::IndexSet;
use crate::publish::Views;

/// Indexes folding with tree-state's nodes
const NODE_TAKERS: &[IndexKind] = &[
    IndexKind::CompactBlockV2,
    #[cfg(feature = "verification")]
    IndexKind::VerificationV2,
];

/// `covers` ∋ a [`NODE_TAKERS`] index (tree-state's fold keeps its nodes)
pub(crate) fn takes_tree_nodes(covers: IndexSet) -> bool {
    NODE_TAKERS.iter().any(|&kind| covers.contains(kind))
}

/// [`FeeWiring`]'s v2 half (default = v2 off)
#[derive(Default)]
pub(crate) struct V2Wiring {
    tree_nodes: Option<TreeNodeSink>,
    feed: Option<(Subscription<BlockFees>, Subscription<BlockTreeNodes>)>,
    roots: bool,
    #[cfg(feature = "verification")]
    pub(crate) verification: Option<crate::verification_v2::Feed>,
}

impl V2Wiring {
    pub(crate) fn subscribed(fees: &mut FeeSink, queue: NonZeroUsize) -> Self {
        let name = IndexKind::CompactBlockV2.name();
        let mut tree_nodes = TreeNodeSink::new();
        let feed = (fees.subscribe(name, queue), tree_nodes.subscribe(name, queue));
        Self { tree_nodes: Some(tree_nodes), feed: Some(feed), ..Self::default() }
    }

    /// `name`'s own queue of tree-state's nodes, every item from here on with its trees' roots
    ///
    /// - panics: compact-block-v2 not subscribed first, or after tree-state's writer took the sink
    #[cfg(feature = "verification")]
    pub(crate) fn rooted_nodes(
        &mut self,
        name: &'static str,
        queue: NonZeroUsize,
    ) -> Subscription<BlockTreeNodes> {
        let tree_nodes = self.tree_nodes.as_mut().expect("subscribed after compact-block-v2");
        self.roots = true;
        tree_nodes.subscribe(name, queue)
    }

    /// Tree-state's sink + whether its items carry roots (`None` = v2 off: plain `run`, no nodes
    /// collected)
    pub(crate) fn take_tree_nodes(&mut self) -> Option<(TreeNodeSink, bool)> {
        Some((self.tree_nodes.take()?, self.roots))
    }
}

/// panics: v2 not subscribed ([`FeeWiring::compact_block_v2`]) or wired twice
pub(crate) fn writer<S>(store: S, fees: &mut FeeWiring) -> (IndexHandle<S::View>, WriterRun)
where
    S: Store<View: SequenceRead + MapRead> + Send + 'static,
{
    let writer = CompactBlockV2IndexWriter::new(store);
    let feed = fees.v2.feed.take().expect("one compact-block-v2 per fee wiring, subscribed");
    let (paid, nodes) = feed;
    (writer.handle(), Box::new(move |blocks| boxed(writer.run(blocks, paid, nodes))))
}

/// compact-block-v2's own fold of `block` onto `parent` into `out`, with its inputs
pub fn fold_compact_block_v2(
    parent: impl SequenceRead,
    block: &Block,
    fees: &BlockFees,
    nodes: &BlockTreeNodes,
    out: &mut BlockChanges,
) {
    zingod_index_compact_block_v2::fold(
        &CompactBlockV2Reader::new(parent),
        block,
        fees,
        nodes,
        out,
    );
}

/// Tree-state's fold + `block`'s nodes (a [`NODE_TAKERS`] index's input)
pub(crate) fn fold_tree_state(
    parent: impl SequenceRead,
    block: &Block,
    out: &mut BlockChanges,
) -> Result<BlockTreeNodes, FoldError> {
    let parent = TreeStateReader::new(parent);
    Ok(zingod_index_tree_state::fold_with_nodes(&parent, block, out)?)
}

/// [`fold_compact_block_v2`] at one [`fold_block`](crate::fold::fold_block) step: `view` =
/// compact-block-v2's own under `parent`
///
/// - `nodes` = tree-state's fold of `block`, `None` (tree-state durable at `block`) = read back
/// - panics: no `fees`, tree-state disabled
pub(crate) fn fold_at<V: SequenceRead>(
    parent: &Views<V>,
    block: &Block,
    fees: Option<&BlockFees>,
    nodes: Option<&BlockTreeNodes>,
    view: OverlayView<V>,
    out: &mut BlockChanges,
) {
    let fees = fees.expect("compact-block-v2 folds after utxo-set's fees");
    let held;
    let nodes = match nodes {
        Some(nodes) => nodes,
        None => {
            let tree_state = parent.tree_state().expect("a v2 index folds with tree-state");
            held = tree_state.block_tree_nodes(block);
            &held
        }
    };
    fold_compact_block_v2(view, block, fees, nodes, out);
}

impl<V: SequenceRead> Views<V> {
    pub fn compact_block_v2(&self) -> Option<CompactBlockV2Reader<OverlayView<V>>> {
        Some(CompactBlockV2Reader::new(self.view(IndexKind::CompactBlockV2)?))
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroUsize, path::Path};

    use zcash_protocol::consensus::H0;
    use zingod_index_compact_block_v2::encode_compact_block_v2;
    use zingod_persistence::{fs::SimFs, DiskEngine, LsmConfig, PersistenceEngine, Store};
    use zingod_primitives::types::{PerPool, TreeSize};
    use zingod_source::testing::{h, p2pkh, MockChain};

    use crate::fold::fold_block;
    use crate::per_index::PerIndex;

    use super::*;

    /// Genesis, then block 1 (a fee-paying spend, 257 sapling outputs: one level-8 node completed),
    /// both folded by the NFS, once with every index covered, once with utxo-set + tree-state
    /// already durable through block 1 (only compact-block-v2 covered: inputs read back)
    ///
    /// - v2 record at 1 = utxo-set's fees + tree-state's nodes, either way, byte for byte
    /// - its nodes: one sapling node at level 8, tree sizes (257, 1, 0)
    #[test]
    fn compact_block_v2_folds_with_utxo_sets_fees_and_tree_states_nodes_folded_or_durable() {
        let alice = p2pkh([0xaa; 20]);
        let mut chain =
            MockChain::regtest().genesis_with(|b| b.coinbase(|c| c.pay(&alice, 50_000)));
        let funding = chain.output(chain.genesis(), 0, 0);
        let one = chain.mine(|b| {
            b.tx(|t| {
                let t = t.spend(funding).pay(&alice, 49_000).fee(1_000).orchard_action(0x04, 1);
                (0..257).fold(t, |t, leaf| t.sapling_output(leaf))
            })
        });
        let blocks = [chain.block(chain.genesis().hash), chain.block(one.hash)];
        let fees = chain.fees(one.hash);
        let v2 = IndexKind::CompactBlockV2;
        let enabled = [IndexKind::UtxoSet, IndexKind::TreeState, v2];

        let mut records = Vec::new();
        for (case, covers) in [("every index covered", &enabled[..]), ("v2 alone", &[v2][..])] {
            let engine = DiskEngine::new(SimFs::new(), LsmConfig::default());
            let mut durable = PerIndex::default();
            for kind in enabled {
                let schema = crate::schema(kind, crate::nfs::tests::NETWORK);
                let mut store =
                    engine.open(Path::new(kind.name()), &schema, NonZeroUsize::MAX).expect("fresh");
                if !covers.contains(&kind) {
                    for block in blocks {
                        let mut out = store.changes(block.block_ref());
                        let parent = store.applied();
                        let folded = crate::fold(kind, parent, block, None, &mut out);
                        folded.expect("canonical block");
                        store.apply(out);
                    }
                    store.commit().expect("SimFs commit");
                }
                durable.insert(kind, store.durable());
            }
            let covers: IndexSet = covers.iter().copied().collect();

            let root = Views::at(&durable, &PerIndex::default(), None);
            let folded = fold_block(&root, blocks[0], covers).expect("folds");
            let parent = Views::at(&durable, &folded.layers, Some(H0));
            let folded = fold_block(&parent, blocks[1], covers).expect("folds");

            let views = Views::at(&durable, &folded.layers, Some(h(1)));
            let nodes = views.tree_state().expect("enabled").block_tree_nodes(blocks[1]);
            let expected = encode_compact_block_v2(blocks[1], &fees, &nodes);
            let record = views.compact_block_v2().expect("enabled").block(h(1));
            assert_eq!(
                record,
                Some(expected),
                "{case}: record 1 = utxo-set's fees + tree-state's nodes"
            );
            let shape = (nodes.completed.map(|level| level.len()), nodes.sizes);
            let sizes = PerPool { sapling: 257, orchard: 1, ironwood: 0 }.map(TreeSize::from);
            let one_node = PerPool { sapling: 1, orchard: 0, ironwood: 0 };
            assert_eq!(shape, (one_node, sizes), "{case}: (nodes completed, sizes after)");
            records.push(record);
        }
        assert_eq!(records[0], records[1], "folded inputs = read-back inputs");
    }
}
