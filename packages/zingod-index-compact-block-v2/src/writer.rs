//! compact_block_v2 writer: the finalized stream → one [`fold`] per block → its store
//!
//! - inputs: one [`BlockFees`] off utxo-set's sink + one [`BlockTreeNodes`] off tree-state's, per
//!   step, held heights included (each producer republishes held heights off its own tables)

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use zingod_persistence::{BlockChanges, SequenceRead, Store};
use zingod_primitives::types::{Block, BlockFees, BlockTreeNodes};
use zingod_sync::IndexKind;
use zingod_sync::{
    apply, assert_next, blocking, commit, held, ran, IndexHandle, IndexPublisher, Step,
    Subscription,
};

use crate::{encode_compact_block_v2, CompactBlockV2Reader, BLOCKS};

const NAME: &str = IndexKind::CompactBlockV2.name();

pub struct CompactBlockV2IndexWriter<S: Store> {
    store: S,
    publisher: IndexPublisher<S::View>,
}

impl<S: Store<View: SequenceRead>> CompactBlockV2IndexWriter<S> {
    pub fn new(store: S) -> Self {
        zingod_sync::assert_dense(&store.durable(), BLOCKS);
        let publisher = IndexPublisher::new(&store);
        Self { store, publisher }
    }

    pub fn handle(&self) -> IndexHandle<S::View> {
        self.publisher.handle()
    }

    /// Follows `blocks`, `fees` (utxo-set's), `nodes` (tree-state's) through their `Shutdown` (a
    /// failure panics)
    ///
    /// - commits after the finalized tip + at `Shutdown` (a full buffer commits on its own)
    pub async fn run(
        self,
        mut blocks: Subscription<Block>,
        mut fees: Subscription<BlockFees>,
        mut nodes: Subscription<BlockTreeNodes>,
    ) {
        let Self { mut store, publisher } = self;
        while let Some(run) = blocks.next_run().await {
            let started = Instant::now();
            let mut inputs = Vec::with_capacity(run.blocks.len());
            for block in &run.blocks {
                let paid = next_for(&mut fees, block, |fees| fees.belongs_to(block)).await;
                let streamed = next_for(&mut nodes, block, |nodes| nodes.belongs_to(block)).await;
                inputs.push((paid, streamed));
            }
            let write;
            (store, write) = blocking(move || {
                let mut write = Duration::ZERO;
                for (block, (fees, nodes)) in run.blocks.iter().zip(&inputs) {
                    if !held(&store, block) {
                        let mut changes = store.changes(block.block_ref());
                        let parent = CompactBlockV2Reader::new(store.applied());
                        fold(&parent, block, fees, nodes, &mut changes);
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
        let ended = matches!(fees.next().await, Step::Shutdown);
        assert!(
            ended && matches!(nodes.next().await, Step::Shutdown),
            "{NAME}: inputs past the last block"
        );
    }
}

/// `block`'s item off another index's sink
async fn next_for<T>(
    items: &mut Subscription<T>,
    block: &Block,
    belongs: impl FnOnce(&T) -> bool,
) -> Arc<T> {
    let height = block.header().height;
    let Step::Apply(item) = items.next().await else {
        panic!("{NAME}: an input stream ended before block {height}");
    };
    assert!(belongs(&item), "{NAME}: input at {height} for another block");
    item
}

/// `block` + its `fees` + its tree `nodes` onto `parent`: its one record
///
/// - sizes = tree-state's (`nodes.sizes`): no parent record read per fold
pub fn fold<V: SequenceRead>(
    parent: &CompactBlockV2Reader<V>,
    block: &Block,
    fees: &BlockFees,
    nodes: &BlockTreeNodes,
    out: &mut BlockChanges,
) {
    assert_next(out, parent.view().tip(), block);
    out.sequence(BLOCKS).append(&encode_compact_block_v2(block, fees, nodes));
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use zcash_protocol::consensus::NetworkType;
    use zingod_persistence::{fs::SimFs, DiskStore};
    use zingod_primitives::types::{PerPool, TreeNode, TreeSizes};
    use zingod_source::testing::MockChain;
    use zingod_sync::testing::{open, step, Writer, QUEUE};
    use zingod_sync::{FeeSink, TreeNodeSink};

    use super::*;

    /// Writer fed fees + tree nodes, stopped after block 2, reopened and resent 1..=4 (held 1, 2:
    /// both inputs popped, blocks skipped)
    ///
    /// - each record = `encode_compact_block_v2` of its block + inputs
    #[tokio::test]
    async fn records_carry_both_feeds_inputs_across_a_reopen() {
        let mut mock = MockChain::regtest();
        for at in 1u32..=4 {
            mock.mine(|b| b.tx(|t| t.sapling_output(at).orchard_action(at, at)));
        }
        let blocks = mock.blocks(mock.tip());
        let fees: Vec<BlockFees> = blocks.iter().map(|b| mock.fees(b.header().hash)).collect();
        let mut sizes = TreeSizes::ZERO;
        let nodes: Vec<BlockTreeNodes> = blocks
            .iter()
            .map(|block| {
                let height = block.header().height;
                sizes = sizes.advance(block);
                let byte = u8::try_from(u32::from(height)).expect("<= 4");
                let completed = PerPool::from_fn(|_| vec![TreeNode([byte; 32])]);
                let frontier = BlockTreeNodes::frontier_due(height).then(PerPool::default);
                BlockTreeNodes {
                    height,
                    hash: block.header().hash,
                    sizes,
                    completed,
                    frontier,
                    roots: None,
                }
            })
            .collect();
        let schema = crate::schema(NetworkType::Regtest);
        let start = |store: DiskStore| {
            let index = CompactBlockV2IndexWriter::new(store);
            let (mut fee_sink, mut node_sink) = (FeeSink::new(), TreeNodeSink::new());
            let (paid, streamed) =
                (fee_sink.subscribe(NAME, QUEUE), node_sink.subscribe(NAME, QUEUE));
            let writer = Writer::spawn(index.handle(), QUEUE, move |blocks| {
                index.run(blocks, paid, streamed)
            });
            (writer, fee_sink, node_sink)
        };
        let (fs, commit_each) = (SimFs::new(), NonZeroUsize::MIN);
        let (mut writer, mut fee_sink, mut node_sink) = start(open(&fs, &schema, commit_each));
        for (pass, heights) in [0..=2usize, 1..=4].into_iter().enumerate() {
            if pass > 0 {
                fee_sink.shutdown();
                node_sink.shutdown();
                writer.stop().await.expect("stops at Shutdown");
                (writer, fee_sink, node_sink) = start(open(&fs, &schema, commit_each));
            }
            let through = blocks[*heights.end()].header().height;
            for height in heights {
                fee_sink.send(Step::Apply(Arc::new(fees[height].clone()))).await;
                node_sink.send(Step::Apply(Arc::new(nodes[height].clone()))).await;
                writer.send(step(&blocks[height])).await;
            }
            writer.durable_at(through).await;
        }
        fee_sink.shutdown();
        node_sink.shutdown();
        let durable = writer.stop().await.expect("stops at Shutdown").durable_view();

        let reader = CompactBlockV2Reader::new(durable);
        for (at, block) in blocks.iter().enumerate() {
            let record = encode_compact_block_v2(block, &fees[at], &nodes[at]);
            assert_eq!(reader.block(block.header().height), Some(record), "record {at}");
        }
    }
}
