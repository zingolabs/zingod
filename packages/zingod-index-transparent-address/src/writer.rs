//! transparent_address writer: the finalized stream → one [`fold`] per block → its store

use std::time::{Duration, Instant};

use zcash_protocol::TxId;
use zingod_persistence::{BlockChanges, MapRead, Store};
use zingod_primitives::types::{Block, TransparentLock};
use zingod_sync::{
    apply, assert_next, blocking, commit, held, ran, IndexHandle, IndexPublisher, Subscription,
};

use crate::{
    address::{AddressKey, PqKey},
    layout::{
        encode_pq_receive, encode_receive, encode_spend, encode_spent_key, PqReceiveKey,
        PqReceiveRow, ReceiveKey, ReceiveRow, Spend,
    },
    TransparentAddressReader, PQ_RECEIVES, RECEIVES, SPENT,
};

pub struct TransparentAddressIndexWriter<S: Store> {
    store: S,
    publisher: IndexPublisher<S::View>,
}

impl<S: Store<View: MapRead>> TransparentAddressIndexWriter<S> {
    pub fn new(store: S) -> Self {
        let publisher = IndexPublisher::new(&store);
        Self { store, publisher }
    }

    pub fn handle(&self) -> IndexHandle<S::View> {
        self.publisher.handle()
    }

    /// Follows `blocks` through `Shutdown` (a failure panics)
    ///
    /// - commits after the finalized tip + at `Shutdown` (a full buffer commits on its own)
    pub async fn run(self, mut blocks: Subscription<Block>) {
        let Self { mut store, publisher } = self;
        while let Some(run) = blocks.next_run().await {
            let started = Instant::now();
            let write;
            (store, write) = blocking(move || {
                let mut write = Duration::ZERO;
                for block in &run.blocks {
                    if !held(&store, block) {
                        let mut changes = store.changes(block.block_ref());
                        fold(&TransparentAddressReader::new(store.applied()), block, &mut changes);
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
    }
}

/// `block` onto `parent`: its `receives`, `pq_receives` and `spent` rows
///
/// - projection, no lookups: a spend keyed by its outpoint (all a transparent input carries),
///   never resolved to an address
/// - `spent` = both input kinds (one outpoint index space, ZIP 273)
pub fn fold<V: MapRead>(
    parent: &TransparentAddressReader<V>,
    block: &Block,
    out: &mut BlockChanges,
) {
    assert_next(out, parent.view().tip(), block);
    let height = block.header().height;
    for tx in block.transactions() {
        // coinbase inputs elided upstream (`zingod-source` decode.rs)
        let mut spent = out.map(SPENT);
        for input in tx.transparent.spent() {
            let key = encode_spent_key(&TxId::from_bytes(*input.hash()), input.n());
            spent.insert(&key, &encode_spend(&Spend { height, spender: tx.txid }));
        }
        for (vout, output) in (0u32..).zip(&tx.transparent.outputs) {
            let (txid, value) = (tx.txid, output.value);
            match &output.lock {
                TransparentLock::Script(script) => {
                    let address = AddressKey::of_script(&script.0 .0);
                    let key = ReceiveKey { address, height, txid, vout };
                    let (key, value) = encode_receive(&ReceiveRow { key, value });
                    out.map(RECEIVES).insert(&key, &value);
                }
                TransparentLock::Pq(lock) => {
                    let key = PqReceiveKey { lock: PqKey::from(lock), height, txid, vout };
                    let (key, value) = encode_pq_receive(&PqReceiveRow { key, value });
                    out.map(PQ_RECEIVES).insert(&key, &value);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use proptest::collection::vec;
    use proptest::prelude::{prop_assert_eq, Strategy, TestCaseError};
    use zcash_protocol::consensus::{BlockHeight, NetworkType, H0};
    use zcash_protocol::value::Zatoshis;
    use zcash_script::script::Code;
    use zcash_transparent::address::{Script, TransparentAddress};
    use zcash_transparent::bundle::{pq, OutPoint};
    use zingod_persistence::{fs::SimFs, DiskStore, DiskView, Schema, View};
    use zingod_primitives::types::PqLock;
    use zingod_source::testing::{h, p2pkh, raw_v7_transparent, MockChain};
    use zingod_sync::testing::{
        block_on_paused, moves, open, step, write_buffers, FinalizedStreamFixture, Move, Writer,
        QUEUE,
    };

    use super::*;
    use crate::{
        address::{AddressKey, ReceiverKey},
        layout::Received,
        AddressUtxo, Receiver, ServeError,
    };

    const SCHEMA: Schema = crate::schema(NetworkType::Regtest);

    fn start(store: DiskStore) -> Writer<DiskView> {
        let writer = TransparentAddressIndexWriter::new(store);
        Writer::spawn(writer.handle(), QUEUE, move |blocks| writer.run(blocks))
    }

    /// Genesis pays alice 500, bob 70, an opaque script 1; block 1 spends alice's, pays bob 490
    ///
    /// - its `BlockChanges` = spend under the outpoint + bob's receive (nothing looked up)
    /// - read over parent + it: alice's receive spent by block 1, bob's two unspent, opaque kept
    #[test]
    fn a_spend_folded_on_its_parent_retires_the_receive_the_parent_holds() {
        let zats = |n: u64| Zatoshis::from_u64(n).expect("in supply");
        let opaque = Script(Code(vec![0x6a]));
        let mut chain = MockChain::regtest().genesis_with(|b| {
            b.coinbase(|c| {
                c.pay(&p2pkh([0xa1; 20]), 500).pay(&p2pkh([0xb0; 20]), 70).pay(&opaque, 1)
            })
        });
        let paid = chain.output(chain.genesis(), 0, 0);
        let one = chain.mine(|b| b.tx(|t| t.spend(paid.clone()).pay(&p2pkh([0xb0; 20]), 490)));
        let blocks = chain.blocks(one);
        let (alice, bob) = (AddressKey::p2pkh([0xa1; 20]), AddressKey::p2pkh([0xb0; 20]));
        let mut store = open(&SimFs::new(), &SCHEMA, NonZeroUsize::MAX);
        let mut genesis = store.changes(blocks[0].block_ref());
        fold(&TransparentAddressReader::new(store.applied()), &blocks[0], &mut genesis);
        store.apply(genesis);

        let mut changes = store.changes(blocks[1].block_ref());
        fold(&TransparentAddressReader::new(store.applied()), &blocks[1], &mut changes);

        let (coinbase, spender) = (chain.tx(chain.genesis(), 0).txid, chain.tx(one, 1).txid);
        let spent: Vec<_> = changes.inserts(SPENT).map(|(k, v)| (k.to_vec(), v.to_vec())).collect();
        let spend = encode_spend(&Spend { height: h(1), spender });
        let spent_key = encode_spent_key(&coinbase, paid.n());
        assert_eq!(spent, vec![(spent_key.to_vec(), spend.to_vec())], "spent: alice's outpoint");
        let bob_receive = ReceiveRow {
            key: ReceiveKey { address: bob, height: h(1), txid: spender, vout: 0 },
            value: zats(490),
        };
        let (key, value) = encode_receive(&bob_receive);
        let receives: Vec<_> = changes.inserts(RECEIVES).collect();
        assert_eq!(receives, vec![(&key[..], &value[..])], "receives: bob's 490 only");

        store.apply(changes);
        let read = TransparentAddressReader::new(store.applied());
        let asked = [alice, bob, AddressKey::opaque()].map(ReceiverKey::Address);
        let unspent = read.unspent(&asked, H0, usize::MAX);
        let at_genesis =
            |vout, value| Received { height: H0, txid: coinbase, vout, value: zats(value) };
        let expected =
            vec![vec![], vec![at_genesis(1, 70), bob_receive.received()], vec![at_genesis(2, 1)]];
        assert_eq!(unspent, Some(expected), "unspent of [alice, bob, opaque]");
        let spends = read.spends_of(&[at_genesis(0, 500)]);
        assert_eq!(
            spends,
            vec![Some(Spend { height: h(1), spender })],
            "alice's receive: spent by 1"
        );
    }

    /// ZIP 273 over three blocks: genesis pays alice 1 000; block 1's v7 tx spends it, pays bob
    /// 300 (index 0) + lock `bonsai` 600 (index 1 = after the legacy output); block 2's v7 tx
    /// spends that by a post-quantum input, pays `bonsai` 250 + `other` 300 (a second lock)
    ///
    /// - block 1's `BlockChanges`: the lock's receive in `pq_receives` only, bob's in `receives`
    /// - one request mixing locks and an address: each its own utxos and balance, the spent 600
    ///   gone
    /// - `as_of(1)`: the 600 still unspent
    #[test]
    fn a_post_quantum_output_is_received_by_its_lock_and_retired_by_a_post_quantum_input() {
        let zats = |n: u64| Zatoshis::from_u64(n).expect("in supply");
        let lock = |fill: u8| PqLock {
            format: pq::Format::V0,
            scheme: pq::Scheme::BONSAI,
            commitment: pq::Commitment::from_bytes([fill; 32]),
        };
        let (bonsai, other) = (lock(0xcc), lock(0xdd));
        let bob = TransparentAddress::PublicKeyHash([0xb0; 20]);
        let mut chain =
            MockChain::regtest().genesis_with(|b| b.coinbase(|c| c.pay(&p2pkh([0xa1; 20]), 1_000)));
        let alice_paid = chain.output(chain.genesis(), 0, 0);
        let pays_bob = p2pkh([0xb0; 20]);
        let (funding, raw) = raw_v7_transparent(
            std::slice::from_ref(&alice_paid),
            &[(&pays_bob, 300)],
            &[],
            &[(bonsai, 600)],
            100,
        );
        chain.mine(|b| b.raw_tx(raw));
        let locked = OutPoint::new(funding.into(), 1);
        let (moving, raw) = raw_v7_transparent(
            &[],
            &[],
            std::slice::from_ref(&locked),
            &[(bonsai, 250), (other, 300)],
            50,
        );
        let two = chain.mine(|b| b.raw_tx(raw));
        let blocks = chain.blocks(two);
        let mut store = open(&SimFs::new(), &SCHEMA, NonZeroUsize::MAX);
        let mut genesis = store.changes(blocks[0].block_ref());
        fold(&TransparentAddressReader::new(store.applied()), &blocks[0], &mut genesis);
        store.apply(genesis);

        let mut changes = store.changes(blocks[1].block_ref());
        fold(&TransparentAddressReader::new(store.applied()), &blocks[1], &mut changes);

        let locked_receive = PqReceiveRow {
            key: PqReceiveKey { lock: PqKey::from(&bonsai), height: h(1), txid: funding, vout: 1 },
            value: zats(600),
        };
        let (key, value) = encode_pq_receive(&locked_receive);
        let pq_receives: Vec<_> = changes.inserts(PQ_RECEIVES).collect();
        assert_eq!(pq_receives, vec![(&key[..], &value[..])], "pq_receives: the lock's 600");
        let bob_receive = ReceiveRow {
            key: ReceiveKey {
                address: AddressKey::p2pkh([0xb0; 20]),
                height: h(1),
                txid: funding,
                vout: 0,
            },
            value: zats(300),
        };
        let (key, value) = encode_receive(&bob_receive);
        let receives: Vec<_> = changes.inserts(RECEIVES).collect();
        assert_eq!(receives, vec![(&key[..], &value[..])], "receives: bob's 300 only");

        store.apply(changes);
        let mut changes = store.changes(blocks[2].block_ref());
        fold(&TransparentAddressReader::new(store.applied()), &blocks[2], &mut changes);
        store.apply(changes);
        let read = TransparentAddressReader::new(store.applied());
        let asked = [Receiver::Pq(bonsai), Receiver::Address(bob), Receiver::Pq(other)];
        let utxo = |txid: TxId, vout, height, value| AddressUtxo {
            outpoint: OutPoint::new(txid.into(), vout),
            height: h(height),
            value: zats(value),
        };
        let expected = vec![
            vec![utxo(moving, 0, 2, 250)],
            vec![utxo(funding, 0, 1, 300)],
            vec![utxo(moving, 1, 2, 300)],
        ];
        assert_eq!(read.utxos_of(&asked, H0), Ok(expected), "utxos of [bonsai, bob, other]");
        let balances = read.balances(&asked);
        assert_eq!(balances, Ok(vec![zats(250), zats(300), zats(300)]), "balances, same order");
        let touching = read.transactions(&bonsai, H0, h(2));
        assert_eq!(touching, Ok(vec![funding, moving]), "bonsai: paid by 1, spent + paid by 2");
        let at_one = read.clone().as_of(h(1));
        let unspent = at_one.utxos_of(&[bonsai], H0);
        assert_eq!(unspent, Ok(vec![vec![utxo(funding, 1, 1, 600)]]), "as_of(1): the 600 unspent");
    }

    /// Ten one-block commits, crashed at every persistence point: each state reopens to a durable
    /// prefix with each receiver's one unspent output and balance exact, takes the next block
    ///
    /// - write_buffer = 1 byte (each block commits as it arrives)
    /// - block `h`'s coinbase pays alice `h + 1` zats (vout 0); its v7 tx spends block `h - 1`'s
    ///   coinbase + its tx's lock output, pays the lock `h` zats (index 0: no legacy output)
    #[tokio::test]
    async fn every_crash_state_of_one_block_commits_reopens_to_a_durable_prefix() {
        let alice = TransparentAddress::PublicKeyHash([0xa1; 20]);
        let pays_alice = p2pkh([0xa1; 20]);
        let lock = PqLock {
            format: pq::Format::V0,
            scheme: pq::Scheme::BONSAI,
            commitment: pq::Commitment::from_bytes([0xcc; 32]),
        };
        let asked = [Receiver::Address(alice), Receiver::Pq(lock)];
        let mut chain =
            MockChain::regtest().genesis_with(|b| b.coinbase(|c| c.pay(&pays_alice, 1)));
        for height in 1u8..=10 {
            let paid = u64::from(height);
            let coinbase = chain.output(chain.tip(), 0, 0);
            let locked: Vec<OutPoint> =
                (height > 1).then(|| chain.output(chain.tip(), 1, 0)).into_iter().collect();
            let fee = if height > 1 { paid - 1 } else { 0 };
            let (_, raw) = raw_v7_transparent(&[coinbase], &[], &locked, &[(lock, paid)], fee);
            chain.mine(|b| b.coinbase(|c| c.pay(&pays_alice, paid + 1)).raw_tx(raw));
        }
        let blocks = chain.blocks(chain.tip());
        // `count` blocks held, last = `count - 1`: alice's one unspent = its coinbase, worth
        // `count`; the lock's = its tx's output 0, worth `count - 1` (none at genesis)
        let unspent_after = |count: u32| -> Vec<Vec<AddressUtxo>> {
            let Some(last) = count.checked_sub(1) else { return vec![vec![], vec![]] };
            let at = chain.at(h(last));
            let utxo = |slot, value: u32| AddressUtxo {
                outpoint: chain.output(at, slot, 0),
                height: h(last),
                value: Zatoshis::from_u64(u64::from(value)).expect("in supply"),
            };
            let locked = if last == 0 { vec![] } else { vec![utxo(1, last)] };
            vec![vec![utxo(0, count)], locked]
        };
        let (fs, recording) = SimFs::recording();
        let mut writer = start(open(&fs, &SCHEMA, NonZeroUsize::MIN));
        for (acked, block) in (1u64..).zip(&blocks[..10]) {
            writer.send(step(block)).await;
            writer.durable_at(block.header().height).await;
            fs.set_tag(acked);
        }
        writer.stop().await.expect("stops at Shutdown");

        let states = recording.crash_states();
        assert!(states.len() > 20, "enumerated {} crash states", states.len());
        for state in states {
            let store = open(&state.fs, &SCHEMA, NonZeroUsize::MAX);
            // one block per commit: blocks held = commits recovered
            let count = store.durable().tip().map_or(0, |tip| u32::from(tip.height) + 1);
            let label = format!("{}: recovered {count} blocks, next height {count}", state.label);
            let acked = [state.tag, state.tag + 1].map(|tag| tag.min(10));
            assert!(acked.contains(&u64::from(count)), "{label}: acknowledged {acked:?}");
            let reader = TransparentAddressReader::new(store.durable());
            let balances = [count, count.saturating_sub(1)]
                .map(|zats| Zatoshis::from_u64(u64::from(zats)).expect("in supply"));
            let utxos = reader.utxos_of(&asked, h(0));
            assert_eq!(utxos, Ok(unspent_after(count)), "{label}: utxos of [alice, lock]");
            let served = reader.balances(&asked);
            assert_eq!(served, Ok(balances.to_vec()), "{label}: balances of [alice, lock]");

            let writer = start(store);
            writer.send(step(chain.block(chain.at(h(count)).hash))).await;
            writer.stop().await.unwrap_or_else(|error| panic!("{label}: {error}"));
            let after = TransparentAddressReader::new(
                open(&state.fs, &SCHEMA, NonZeroUsize::MAX).durable(),
            );
            let utxos = after.utxos_of(&asked, h(0));
            assert_eq!(utxos, Ok(unspent_after(count + 1)), "{label}: utxos after next");
        }
    }

    /// Tracked receivers, by `Pay::owner`: 0..3 = these p2pkh hashes, 3 + 4 = Bonsai locks to
    /// these commitments
    const P2PKH: [[u8; 20]; 3] = [[0xa0; 20], [0xa1; 20], [0xa2; 20]];
    const LOCKED: [[u8; 32]; 2] = [[0xcc; 32], [0xdd; 32]];
    const OWNERS: usize = 5;
    /// Untracked p2pkh: genesis funds it, every planned tx spends it + pays the change back (vout
    /// last)
    const FAUCET: [u8; 20] = [0xff; 20];
    const FAUCET_FUNDS: u64 = 1_000_000_000;

    #[derive(Debug, Clone, Copy)]
    struct Pay {
        owner: usize,
        zats: u64,
    }

    /// One block's tx after genesis
    ///
    /// - `spends[i]` = the `spends[i]`-th output unspent before this block (oldest first, past the
    ///   end = no spend)
    #[derive(Debug, Clone)]
    struct BlockPlan {
        pays: Vec<Pay>,
        spends: Vec<usize>,
    }

    fn block_plans() -> impl Strategy<Value = Vec<BlockPlan>> {
        let pay = (0..OWNERS, 1u64..1_000).prop_map(|(owner, zats)| Pay { owner, zats });
        let plan = (vec(pay, 0..3), vec(0usize..4, 0..3))
            .prop_map(|(pays, spends)| BlockPlan { pays, spends });
        vec(plan, 1..10)
    }

    /// Naive UTXO set row: one tracked output as mined
    #[derive(Debug)]
    struct Output {
        owner: usize,
        outpoint: OutPoint,
        zats: u64,
        received: (BlockHeight, zcash_protocol::TxId),
        spent: Option<(BlockHeight, zcash_protocol::TxId)>,
    }

    /// One address's answers
    #[derive(Debug, PartialEq)]
    struct Answers {
        utxos: Vec<AddressUtxo>,
        balance: Zatoshis,
        transactions: Vec<zcash_protocol::TxId>,
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig {
            cases: 64,
            ..proptest::prelude::ProptestConfig::default()
        })]

        /// Random spend graphs through random finalized streams (runs, restarts, write buffers):
        /// once every move commits, each address's utxos, balance and transactions equal a naive
        /// UTXO set's
        #[test]
        fn random_histories_answer_like_a_naive_utxo_set(
            plans in block_plans(),
            moves in moves(),
            write_buffer in write_buffers(),
        ) {
            block_on_paused(random_history(plans, moves, write_buffer))?;
        }
    }

    async fn random_history(
        plans: Vec<BlockPlan>,
        moves: Vec<Move>,
        write_buffer: NonZeroUsize,
    ) -> Result<(), TestCaseError> {
        let locks = LOCKED.map(|commitment| PqLock {
            format: pq::Format::V0,
            scheme: pq::Scheme::BONSAI,
            commitment: pq::Commitment::from_bytes(commitment),
        });
        let receiver = |owner: usize| match owner.checked_sub(P2PKH.len()) {
            None => Receiver::Address(TransparentAddress::PublicKeyHash(P2PKH[owner])),
            Some(nth) => Receiver::Pq(locks[nth]),
        };
        // chain + naive UTXO set, built together
        let mut chain = MockChain::regtest()
            .genesis_with(|b| b.coinbase(|c| c.pay(&p2pkh(FAUCET), FAUCET_FUNDS)));
        let mut faucet = (chain.output(chain.genesis(), 0, 0), FAUCET_FUNDS);
        let mut outputs: Vec<Output> = Vec::new();
        for (height, plan) in (1u32..).zip(&plans) {
            let unspent: Vec<usize> =
                (0..outputs.len()).filter(|&at| outputs[at].spent.is_none()).collect();
            let mut spent: Vec<usize> =
                plan.spends.iter().filter_map(|&nth| unspent.get(nth).copied()).collect();
            spent.sort_unstable();
            spent.dedup();
            let inputs = faucet.1 + spent.iter().map(|&at| outputs[at].zats).sum::<u64>();
            let change = inputs - plan.pays.iter().map(|pay| pay.zats).sum::<u64>();
            let outpoint = |at: &usize| outputs[*at].outpoint.clone();
            let (from_addresses, from_locks): (Vec<usize>, Vec<usize>) =
                spent.iter().partition(|&&at| outputs[at].owner < P2PKH.len());
            let spends: Vec<OutPoint> =
                [faucet.0.clone()].into_iter().chain(from_addresses.iter().map(outpoint)).collect();
            let pq_spends: Vec<OutPoint> = from_locks.iter().map(outpoint).collect();
            let (to_addresses, to_locks): (Vec<Pay>, Vec<Pay>) =
                plan.pays.iter().partition(|pay| pay.owner < P2PKH.len());
            let scripts: Vec<(Script, u64)> = to_addresses
                .iter()
                .map(|pay| (p2pkh(P2PKH[pay.owner]), pay.zats))
                .chain([(p2pkh(FAUCET), change)])
                .collect();
            let pays: Vec<(&Script, u64)> = scripts.iter().map(|(to, zats)| (to, *zats)).collect();
            let pq_pays: Vec<(PqLock, u64)> =
                to_locks.iter().map(|pay| (locks[pay.owner - P2PKH.len()], pay.zats)).collect();
            let (txid, raw) = raw_v7_transparent(&spends, &pays, &pq_spends, &pq_pays, 0);
            let mined = chain.mine(|b| b.raw_tx(raw));
            let tx = (h(height), txid);
            for &at in &spent {
                outputs[at].spent = Some(tx);
            }
            // outpoint order (ZIP 273): legacy outputs, the faucet's change last, then the locks'
            let in_outpoint_order =
                to_addresses.iter().map(Some).chain([None]).chain(to_locks.iter().map(Some));
            for (vout, pay) in (0u32..).zip(in_outpoint_order) {
                let outpoint = chain.output(mined, 1, vout);
                match pay {
                    None => faucet = (outpoint, change),
                    Some(pay) => outputs.push(Output {
                        owner: pay.owner,
                        outpoint,
                        zats: pay.zats,
                        received: tx,
                        spent: None,
                    }),
                }
            }
        }
        let blocks = chain.blocks(chain.tip());
        // naive answers once heights `0..=tip` are indexed
        let expected = |owner: usize, tip: Option<BlockHeight>| {
            let visible = |&(height, _): &(BlockHeight, zcash_protocol::TxId)| Some(height) <= tip;
            let mine =
                outputs.iter().filter(|output| output.owner == owner && visible(&output.received));
            let mut utxos = Vec::new();
            let mut transactions = Vec::new();
            for output in mine {
                transactions.push(output.received);
                match output.spent.filter(visible) {
                    Some(spender) => transactions.push(spender),
                    None => utxos.push(AddressUtxo {
                        outpoint: output.outpoint.clone(),
                        height: output.received.0,
                        value: Zatoshis::from_u64(output.zats).expect("in supply"),
                    }),
                }
            }
            transactions.sort_unstable();
            transactions.dedup();
            let balance = utxos.iter().map(|utxo| utxo.value.into_u64()).sum();
            Answers {
                utxos,
                balance: Zatoshis::from_u64(balance).expect("in supply"),
                transactions: transactions.into_iter().map(|(_, txid)| txid).collect(),
            }
        };

        let fs = SimFs::new();
        let mut stream = FinalizedStreamFixture::new(&blocks);
        let mut writer = start(open(&fs, &SCHEMA, write_buffer));
        for (at, next) in moves.into_iter().enumerate() {
            if next == Move::Reopen {
                writer.stop().await.expect("stops at Shutdown");
                writer = start(open(&fs, &SCHEMA, write_buffer));
            }
            for step in stream.steps(next) {
                writer.send(step).await;
            }
            writer.durable_at(stream.tip()).await;

            let tip = stream.tip();
            let reader = TransparentAddressReader::new(writer.handle().durable_view());
            let refused = |method: &str| {
                let method = method.to_owned();
                move |error: ServeError| {
                    TestCaseError::fail(format!("move {at} {next:?}: {method}: {error}"))
                }
            };
            // every owner in one request, addresses + locks mixed, repeats included: one batched
            // spend lookup, each answer its own receiver's
            let owners = [2usize, 4, 0, 3, 1, 0, 4];
            let addresses = owners.map(receiver);
            let utxos = reader.utxos_of(&addresses, h(0)).map_err(refused("utxos_of"))?;
            let balances = reader.balances(&addresses).map_err(refused("balances"))?;
            for (slot, ((owner, utxos), balance)) in
                owners.into_iter().zip(utxos).zip(balances).enumerate()
            {
                let transactions = match tip {
                    Some(tip) => reader
                        .transactions(&addresses[slot], h(0), tip)
                        .map_err(refused("transactions"))?,
                    None => Vec::new(),
                };
                let served = Answers { utxos, balance, transactions };
                prop_assert_eq!(
                    served,
                    expected(owner, tip),
                    "served vs naive UTXO set, move {} {:?}: owner {} (slot {}), tip {:?}",
                    at,
                    next,
                    owner,
                    slot,
                    tip
                );
            }
        }
        writer.stop().await.expect("stops at Shutdown");
        Ok(())
    }
}
