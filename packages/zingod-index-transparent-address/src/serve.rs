//! Address RPCs over one [`TransparentAddressReader`] (one per request, as of the served tip)
//!
//! - scan `receives`, then one batched `spent` lookup over every outpoint (unspent = a miss)
//! - synchronous: mmapped pages and range walks, so a transport runs these off its async workers

use std::num::NonZeroUsize;

use zcash_protocol::consensus::{BlockHeight, H0};
use zcash_protocol::value::Zatoshis;
use zcash_protocol::TxId;
use zcash_transparent::bundle::OutPoint;
use zingod_persistence::MapRead;

use crate::{address::ReceiverKey, layout::Received, Receiver, TransparentAddressReader};

/// - never an empty result (gap-limit walk must tell "no transactions" from "cannot tell")
/// - transport maps these onto gRPC codes (no transport named in this crate)
/// - `SupplyExceeded` = unspent total past `MAX_MONEY` (block content: coinbase value unchecked)
/// - `TooManyRows` = an exchange's addresses, refused whole (never truncated: a short answer reads
///   as a balance)
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ServeError {
    #[error("unspent total for this address exceeds the money supply")]
    SupplyExceeded,

    #[error("these addresses have more than {limit} receives, the per-request limit")]
    TooManyRows { limit: usize },
}

/// Receives one request may walk unless an operator overrides it
///
/// - light wallet's addresses hold tens to thousands
/// - ~10 ms of range walk at the limit
pub const DEFAULT_MAX_ADDRESS_ROWS: NonZeroUsize =
    NonZeroUsize::new(100_000).expect("100000 is non-zero");

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddressUtxo {
    pub outpoint: OutPoint,
    pub height: BlockHeight,
    pub value: Zatoshis,
}

fn keys<R: Copy + Into<Receiver>>(receivers: &[R]) -> Vec<ReceiverKey> {
    receivers.iter().map(|&receiver| ReceiverKey::from(receiver.into())).collect()
}

fn utxos(unspent: Vec<Vec<Received>>) -> Vec<Vec<AddressUtxo>> {
    let utxo = |row: Received| AddressUtxo {
        outpoint: OutPoint::new(row.txid.into(), row.vout),
        height: row.height,
        value: row.value,
    };
    unspent.into_iter().map(|rows| rows.into_iter().map(utxo).collect()).collect()
}

impl<V: MapRead> TransparentAddressReader<V> {
    fn too_many(&self) -> ServeError {
        ServeError::TooManyRows { limit: self.max_rows().get() }
    }

    /// `GetAddressUtxos`: unspent receives from height `start` (inclusive) to the tip, oldest
    /// first, per receiver in `receivers` order (one batched spend lookup across all of them)
    pub fn utxos_of<R: Copy + Into<Receiver>>(
        &self,
        receivers: &[R],
        start: BlockHeight,
    ) -> Result<Vec<Vec<AddressUtxo>>, ServeError> {
        let unspent = self.unspent(&keys(receivers), start, self.max_rows().get());
        Ok(utxos(unspent.ok_or_else(|| self.too_many())?))
    }

    /// `GetAddressUtxos` with `maxEntries`: per receiver its first `at_most`
    /// [`utxos_of`](Self::utxos_of) + the rest of that last one's height (enough for the first
    /// `at_most` of all of them merged by height)
    ///
    /// - row budget = rows walked, not rows held (a paged walk of any address fits it)
    pub fn first_utxos_of<R: Copy + Into<Receiver>>(
        &self,
        receivers: &[R],
        start: BlockHeight,
        at_most: NonZeroUsize,
    ) -> Result<Vec<Vec<AddressUtxo>>, ServeError> {
        let limit = self.max_rows().get();
        let unspent = self.first_unspent_of(&keys(receivers), start, at_most, limit);
        Ok(utxos(unspent.ok_or_else(|| self.too_many())?))
    }

    /// `GetTaddressBalance`: sum of everything unspent, all of history, per receiver in
    /// `receivers` order (one batched spend lookup across all of them)
    pub fn balances<R: Copy + Into<Receiver>>(
        &self,
        receivers: &[R],
    ) -> Result<Vec<Zatoshis>, ServeError> {
        self.balances_of(&keys(receivers))
    }

    /// [`balances`](Self::balances) by storage key (reaches the opaque key no address parses to)
    pub(crate) fn balances_of(&self, keys: &[ReceiverKey]) -> Result<Vec<Zatoshis>, ServeError> {
        self.unspent(keys, H0, self.max_rows().get())
            .ok_or_else(|| self.too_many())?
            .into_iter()
            .map(|rows| {
                rows.iter()
                    .map(|row| row.value)
                    .sum::<Option<Zatoshis>>()
                    .ok_or(ServeError::SupplyExceeded)
            })
            .collect()
    }

    /// `GetTaddressTransactions`: txids from height `start` to `end`, both inclusive, paying the
    /// receiver or spending from it, in (height, txid) order, each once
    ///
    /// - scanned over all of history, not the range (an in-range spend consumes an output received
    ///   at any earlier height, outpoint = all the block carried)
    pub fn transactions<R: Copy + Into<Receiver>>(
        &self,
        receiver: &R,
        start: BlockHeight,
        end: BlockHeight,
    ) -> Result<Vec<TxId>, ServeError> {
        assert!(start <= end, "range {start}..={end} reversed (ordered at the router)");

        let receiver = ReceiverKey::from((*receiver).into());
        let received =
            self.receives(receiver, H0, self.max_rows().get()).ok_or_else(|| self.too_many())?;
        let mut found = Vec::new();
        for (row, spend) in received.iter().zip(self.spends_of(&received)) {
            if (start..=end).contains(&row.height) {
                found.push((row.height, row.txid));
            }

            let Some(spend) = spend else {
                continue;
            };
            if (start..=end).contains(&spend.height) {
                found.push((spend.height, spend.spender));
            }
        }

        // one tx can pay an address and spend from it, either one twice
        found.sort_unstable();
        found.dedup();

        Ok(found.into_iter().map(|(_, txid)| txid).collect())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use zcash_protocol::consensus::NetworkType;
    use zcash_transparent::address::TransparentAddress;
    use zingod_persistence::{fs::SimFs, Schema, Store};
    use zingod_source::testing::{h, p2pkh, MockChain};
    use zingod_sync::testing::open;

    use super::*;
    use crate::fold;

    const SCHEMA: Schema = crate::schema(NetworkType::Regtest);

    /// - 0, 1 durable, 2 buffered (durable view + layer): 1 pays `paid` 42, 2 spends it to
    ///   `receiver`
    /// - tip 2: spend counts
    /// - `as_of(1)` hides it (view ahead of the served tip)
    #[test]
    fn as_of_hides_rows_past_the_served_tip() {
        let mut chain = MockChain::regtest();
        let one = chain.mine(|b| b.coinbase(|c| c.pay(&p2pkh([0x01; 20]), 42)));
        let paid_out = chain.output(one, 0, 0);
        let two = chain.mine(|b| b.tx(|t| t.spend(paid_out.clone()).pay(&p2pkh([0x02; 20]), 41)));
        let paid = TransparentAddress::PublicKeyHash([0x01; 20]);
        let receiver = TransparentAddress::PublicKeyHash([0x02; 20]);
        let zats = |zats: u64| Zatoshis::from_u64(zats).expect("in supply");
        let mut store = open(&SimFs::new(), &SCHEMA, NonZeroUsize::MAX);
        for (height, block) in chain.blocks(two).iter().enumerate() {
            let mut changes = store.changes(block.block_ref());
            fold(&TransparentAddressReader::new(store.applied()), block, &mut changes);
            store.apply(changes);
            if height == 1 {
                store.commit().expect("SimFs commit");
            }
        }

        let at_two = TransparentAddressReader::new(store.applied());
        let at_one = at_two.clone().as_of(h(1));

        let received = AddressUtxo { outpoint: paid_out, height: h(1), value: zats(42) };
        let (paying, spending) = (chain.tx(one, 0).txid, chain.tx(two, 1).txid);
        let balances = at_two.balances(&[paid, receiver]);
        assert_eq!(balances, Ok(vec![zats(0), zats(41)]), "tip 2: balances of [paid, receiver]");
        assert_eq!(at_two.utxos_of(&[paid], h(0)), Ok(vec![vec![]]), "tip 2: paid's utxos");
        let touching = at_two.transactions(&paid, h(0), h(2));
        assert_eq!(touching, Ok(vec![paying, spending]), "tip 2: paid's transactions");
        let balances = at_one.balances(&[paid, receiver]);
        assert_eq!(balances, Ok(vec![zats(42), zats(0)]), "as_of(1): balances of [paid, receiver]");
        let utxos = at_one.utxos_of(&[paid], h(0));
        assert_eq!(utxos, Ok(vec![vec![received]]), "as_of(1): paid's utxos");
        let touching = at_one.transactions(&paid, h(0), h(2));
        assert_eq!(touching, Ok(vec![paying]), "as_of(1): paid's transactions");
    }

    /// 0 durable, 1 buffered (pays `paid`): a never-paid address, or a start past the tip →
    /// empty, never an error
    #[test]
    fn an_unpaid_address_or_a_start_past_the_tip_answers_empty() {
        let mut chain = MockChain::regtest();
        let one = chain.mine(|b| b.coinbase(|c| c.pay(&p2pkh([0x01; 20]), 42)));
        let paid = TransparentAddress::PublicKeyHash([0x01; 20]);
        let stranger = TransparentAddress::ScriptHash([0xff; 20]);
        let mut store = open(&SimFs::new(), &SCHEMA, NonZeroUsize::MAX);
        for (height, block) in chain.blocks(one).iter().enumerate() {
            let mut changes = store.changes(block.block_ref());
            fold(&TransparentAddressReader::new(store.applied()), block, &mut changes);
            store.apply(changes);
            if height == 0 {
                store.commit().expect("SimFs commit");
            }
        }

        let reader = TransparentAddressReader::new(store.applied());

        let utxos = reader.utxos_of(&[stranger], h(0));
        assert_eq!(utxos, Ok(vec![vec![]]), "stranger's utxos");
        let touching = reader.transactions(&stranger, h(0), h(1));
        assert_eq!(touching, Ok(vec![]), "stranger's transactions");
        assert_eq!(reader.balances(&[stranger]), Ok(vec![Zatoshis::ZERO]), "stranger's balance");
        let touching = reader.transactions(&paid, h(2), h(2));
        assert_eq!(touching, Ok(vec![]), "paid's transactions from 2 (tip 1)");
        assert_eq!(reader.utxos_of(&[paid], h(2)), Ok(vec![vec![]]), "paid's utxos from 2 (tip 1)");
    }

    /// - `alice` paid 10 at 1 (spent at 5), 20 + 21 at 2, 30 at 3, 40 at 4; 0..=3 durable, 4..=5
    ///   buffered
    /// - Capped walk = her first `at_most` utxos + the rest of that last one's height
    /// - Row budget counts only the rows walked → answers where the uncapped walk is refused
    #[test]
    fn a_capped_utxo_walk_stops_at_the_height_holding_its_last_entry() {
        let (pays_alice, pays_bob) = (p2pkh([0x01; 20]), p2pkh([0x02; 20]));
        let alice = TransparentAddress::PublicKeyHash([0x01; 20]);
        let bob = TransparentAddress::PublicKeyHash([0x02; 20]);
        let mut chain = MockChain::regtest();
        let one = chain.mine(|b| b.coinbase(|c| c.pay(&pays_alice, 10)));
        let two = chain.mine(|b| b.coinbase(|c| c.pay(&pays_alice, 20).pay(&pays_alice, 21)));
        let three = chain.mine(|b| b.coinbase(|c| c.pay(&pays_alice, 30)));
        let four = chain.mine(|b| b.coinbase(|c| c.pay(&pays_alice, 40)));
        let spent = chain.output(one, 0, 0);
        let five = chain.mine(|b| b.tx(|t| t.spend(spent).pay(&pays_bob, 9)));
        let mut store = open(&SimFs::new(), &SCHEMA, NonZeroUsize::MAX);
        for (height, block) in chain.blocks(five).iter().enumerate() {
            let mut changes = store.changes(block.block_ref());
            fold(&TransparentAddressReader::new(store.applied()), block, &mut changes);
            store.apply(changes);
            if height == 3 {
                store.commit().expect("SimFs commit");
            }
        }
        let utxo = |block, vout, height, zats| AddressUtxo {
            outpoint: chain.output(block, 0, vout),
            height: h(height),
            value: Zatoshis::from_u64(zats).expect("in supply"),
        };
        let (at_two, also_at_two) = (utxo(two, 0, 2, 20), utxo(two, 1, 2, 21));
        let (at_three, at_four) = (utxo(three, 0, 3, 30), utxo(four, 0, 4, 40));
        let bobs = AddressUtxo { outpoint: chain.output(five, 1, 0), ..utxo(five, 0, 5, 9) };
        let budget = |rows: usize| {
            TransparentAddressReader::new(store.applied())
                .with_max_rows(NonZeroUsize::new(rows).expect("non-zero"))
        };
        let first = |count: usize| NonZeroUsize::new(count).expect("non-zero");
        let over = |limit: usize| ServeError::TooManyRows { limit };

        // rows walked for alice's first utxo: 1 (spent) + 2 (her first's whole height)
        let walked = budget(3);
        let whole_height = vec![at_two.clone(), also_at_two.clone()];
        let capped = walked.first_utxos_of(&[alice], h(0), first(1));
        assert_eq!(capped, Ok(vec![whole_height.clone()]), "budget 3: alice's first 1 from 0");
        let uncapped = walked.utxos_of(&[alice], h(0));
        assert_eq!(uncapped, Err(over(3)), "budget 3: all of alice's 5 rows");
        let capped = budget(2).first_utxos_of(&[alice], h(0), first(1));
        assert_eq!(capped, Err(over(2)), "budget 2: alice's first 1 from 0 walks 3 rows");
        let capped = budget(1).first_utxos_of(&[alice], h(3), first(1));
        assert_eq!(capped, Ok(vec![vec![at_three.clone()]]), "budget 1: alice's first 1 from 3");

        let roomy = budget(100);
        let both = roomy.first_utxos_of(&[alice, bob], h(0), first(1));
        assert_eq!(both, Ok(vec![whole_height, vec![bobs]]), "first 1 of each of [alice, bob]");
        let three_deep = roomy.first_utxos_of(&[alice], h(0), first(3));
        let expected = vec![at_two, also_at_two, at_three, at_four];
        assert_eq!(three_deep, Ok(vec![expected[..3].to_vec()]), "alice's first 3 from 0");
        let every = roomy.first_utxos_of(&[alice], h(0), first(9));
        assert_eq!(every, roomy.utxos_of(&[alice], h(0)), "alice's first 9 = all she holds");
        assert_eq!(every, Ok(vec![expected]), "alice's first 9 from 0");
    }

    /// - Row budget = receives across every address of a request, durable + buffered alike
    /// - At the limit every method answers
    /// - One over → every method refuses whole (never a short list or a partial balance)
    #[test]
    fn a_request_over_its_row_budget_is_refused_whole_by_every_method() {
        let (first, second) = (
            TransparentAddress::PublicKeyHash([0x01; 20]),
            TransparentAddress::PublicKeyHash([0x02; 20]),
        );
        // - `first` paid at 1, 2 and 3, `second` at 2
        // - 0..=2 durable, 3 buffered
        let (pays_first, pays_second) = (p2pkh([0x01; 20]), p2pkh([0x02; 20]));
        let mut chain = MockChain::regtest();
        chain.mine(|b| b.coinbase(|c| c.pay(&pays_first, 10)));
        chain.mine(|b| b.coinbase(|c| c.pay(&pays_first, 10).pay(&pays_second, 10)));
        let three = chain.mine(|b| b.coinbase(|c| c.pay(&pays_first, 10)));
        let mut store = open(&SimFs::new(), &SCHEMA, NonZeroUsize::MAX);
        for (height, block) in chain.blocks(three).iter().enumerate() {
            let mut changes = store.changes(block.block_ref());
            fold(&TransparentAddressReader::new(store.applied()), block, &mut changes);
            store.apply(changes);
            if height == 2 {
                store.commit().expect("SimFs commit");
            }
        }
        let budget = |rows: usize| {
            TransparentAddressReader::new(store.applied())
                .with_max_rows(NonZeroUsize::new(rows).expect("non-zero"))
        };
        let over = |limit: usize| ServeError::TooManyRows { limit };
        let both = [first, second];
        let zats = |zats: u64| Zatoshis::from_u64(zats).expect("in supply");
        let rows = |utxos: Result<Vec<Vec<AddressUtxo>>, _>| utxos.map(|all| all[0].len());

        // `first` alone = 3 rows (2 durable + 1 buffered), both = 4
        let at = budget(3);
        assert_eq!(at.balances(&[first]), Ok(vec![zats(30)]), "budget 3: first's balance");
        assert_eq!(rows(at.utxos_of(&[first], h(0))), Ok(3), "budget 3: first's utxo rows");
        let touching = at.transactions(&first, h(0), h(3)).map(|found| found.len());
        assert_eq!(touching, Ok(3), "budget 3: first's transaction count");
        assert_eq!(at.balances(&both), Err(over(3)), "budget 3: balances of 3 + 1 rows");
        assert_eq!(at.utxos_of(&both, h(0)), Err(over(3)), "budget 3: utxos of 3 + 1 rows");

        let under = budget(2);
        assert_eq!(under.balances(&[first]), Err(over(2)), "budget 2: first's balance");
        assert_eq!(under.utxos_of(&[first], h(0)), Err(over(2)), "budget 2: first's utxos");
        let narrow = under.transactions(&first, h(3), h(3));
        assert_eq!(narrow, Err(over(2)), "budget 2: a narrow range still walks the whole history");
        let from_two = rows(under.utxos_of(&[first], h(2)));
        assert_eq!(from_two, Ok(2), "budget 2: first's utxo rows from height 2");

        let balances = budget(4).balances(&both);
        assert_eq!(balances, Ok(vec![zats(30), zats(10)]), "budget 4: balances of both");
    }
}
