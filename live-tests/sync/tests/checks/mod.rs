//! Zingod held to zebra: the checks every sync profile registers
//!
//! - One `pub` fn per probe, named as the probe (severity, cadence, window = the profile's)
//! - Violation message = both sides' values + the height
//! - Zebra = the reference throughout (`ztest::loadtest::reference`)

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::time::{Duration, SystemTime};

use anyhow::Context as _;
use serde_json::{json, Value};
use ztest::loadtest::reference::{block_diff, shielded, tree_state_diff, Fees, Zebra};
use ztest::prelude::*;
use ztest::sync::{mins, secs};
use ztest::Empty;
use ztest::{sync_ensure, sync_fail};

// ── live-chain tolerances ─────────────────────────────────────────────────────────────────────

/// No block for 15 min ≈ e^-12 at 75 s spacing, e^-36 at 25 s → an older tip = zebra catching up
const LIVE_TIP_AGE: Duration = mins(15);
/// Chain motion between two reads: 3 blocks at 75 s (absorbs a burst), 9 at NU7's 25 s
const CHAIN_MOTION_WINDOW: Duration = secs(225);
/// Target spacing before NU7 (Blossom) and from it (ZIP 218)
const PRE_NU7_SPACING: Duration = secs(75);
const NU7_SPACING: Duration = secs(25);
/// NU7's consensus branch id: its `getblockchaininfo` upgrades key
const NU7_BRANCH: &str = "77190ad9";
/// Below both tips for zebra comparisons (a live tip can reorg under one)
const REORG_MARGIN: u32 = 10;
/// One side's tip trails the other's by a poll: tries, and the wait between them
const TIP_CATCHUP_ATTEMPTS: u32 = 12;
const TIP_CATCHUP_POLL: Duration = secs(5);
/// zebra `getaddressutxos` entries per call (= its cap: more matches → refusal, no truncation)
const ZEBRA_UTXO_PAGE: usize = 100_000;
/// Each side of the durable extent (files → non-finalized state seam)
const SEAM_BLOCKS: u32 = 50;
/// Opening batch + arrivals (block inside the read → violation, retried under the probe's window)
const MEMPOOL_READ: Duration = secs(30);

// ── throughout ────────────────────────────────────────────────────────────────────────────────

/// Each index's durable height at the last look (`None` = none published yet)
pub type DurableExtents = Cell<[Option<u32>; ZingodIndex::ALL.len()]>;

/// Durable = survived an fsync → no reorg, reset or restart takes it back
pub async fn durable_extents_never_shrink(
    last_seen: &DurableExtents,
    zingod: &ZingodIndexer,
) -> anyhow::Result<()> {
    let mut seen = last_seen.get();
    for (ix, last) in ZingodIndex::ALL.into_iter().zip(&mut seen) {
        let Some(now) = zingod.finalized_height(ix).await? else { continue };
        sync_ensure!(last.is_none_or(|was| now >= was), "{ix:?} shrank {last:?} -> {now}");
        *last = Some(now);
    }
    last_seen.set(seen);
    Ok(())
}

/// Tree state at the tree-state index's durable tip (durable = finalized → answered mid-build)
pub async fn committed_tree_states_are_zebras(
    zebra: &ZebraValidator,
    zingod: &ZingodIndexer,
) -> anyhow::Result<()> {
    let Some(at) = zingod.finalized_height(ZingodIndex::TreeState).await? else {
        return Ok(());
    };
    let served = match zingod.get_tree_state(BlockHeight::from_u32(at)).await {
        Ok(served) => served,
        Err(e) if not_serving_yet(&e) => return Ok(()),
        Err(e) => sync_fail!(at = at, "zingod GetTreeState: {e}"),
    };
    let truth = reference(zebra).await?.tree_state(at).await?;
    if let Some(diff) = tree_state_diff(&truth, &served) {
        sync_fail!(at = at, "tree state: {diff}");
    }
    Ok(())
}

/// Block at the compact-block index's durable tip, fees recomputed from zebra
pub async fn committed_blocks_are_zebras(
    zebra: &ZebraValidator,
    zingod: &ZingodIndexer,
) -> anyhow::Result<()> {
    let Some(at) = zingod.finalized_height(ZingodIndex::CompactBlock).await? else {
        return Ok(());
    };
    let served = match zingod.get_block(BlockHeight::from_u32(at)).await {
        Ok(served) => served,
        Err(e) if not_serving_yet(&e) => return Ok(()),
        Err(e) => sync_fail!(at = at, "zingod GetBlock: {e}"),
    };
    let truth = reference(zebra).await?.compact_block(at, Fees::Checked).await?;
    if let Some(diff) = block_diff(&truth, &served) {
        sync_fail!(at = at, "block: {diff}");
    }
    Ok(())
}

// ── at completion: tips ───────────────────────────────────────────────────────────────────────

pub async fn every_index_serves(zingod: &ZingodIndexer) -> anyhow::Result<()> {
    for ix in ZingodIndex::ALL {
        let synced = zingod.synced(ix).await?;
        sync_ensure!(synced == Some(true), "{ix:?} not serving: synced = {synced:?}");
    }
    Ok(())
}

/// zingod's target = zebra's tip → without this, "zingod at the tip" = "wherever zebra stalled"
pub async fn validator_at_network_tip(zebra: &ZebraValidator) -> anyhow::Result<()> {
    let client = zebra.json_rpc().await?;
    let info = client.call_value("getblockchaininfo", json!([])).await?;
    let tip = info["bestblockhash"].as_str().context("getblockchaininfo: no tip hash")?;
    let header = client.call_value("getblockheader", json!([tip])).await?;
    let mined = header["time"].as_u64().with_context(|| format!("tip {tip}: no time"))?;
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_secs();
    let age = secs(now.saturating_sub(mined));
    sync_ensure!(age <= LIVE_TIP_AGE, "zebra's tip {tip} mined {age:?} ago");
    Ok(())
}

/// - Served tip within one `CHAIN_MOTION_WINDOW` of zebra's
/// - Durable tip at most `finalised_depth` deeper
pub async fn served_tip_is_the_validator_tip(
    zebra: &ZebraValidator,
    zingod: &ZingodIndexer,
    finalised_depth: u32,
) -> anyhow::Result<()> {
    let served = u32::from(zingod.latest_block_height().await?);
    let durable = zingod.finalized_height(ZingodIndex::CompactBlock).await?;
    let durable = durable.context("compact-block index published no durable extent")?;
    let tip = u32::from(zebra.chain_height().await?);
    let info = zebra.json_rpc().await?.call_value("getblockchaininfo", json!([])).await?;
    let spacing = match info["upgrades"][NU7_BRANCH]["status"].as_str() {
        Some("active") => NU7_SPACING,
        _ => PRE_NU7_SPACING,
    };
    let slack = u32::try_from(CHAIN_MOTION_WINDOW.as_secs() / spacing.as_secs())?;
    sync_ensure!(served <= tip, "zingod serves {served}, above zebra's tip {tip}");
    sync_ensure!(
        tip - served <= slack,
        "zingod serves {served}, zebra {tip} (slack {slack} at {spacing:?} spacing)"
    );
    let (lag, bound) = (tip - durable, finalised_depth + slack);
    sync_ensure!(lag <= bound, "durable {lag} behind tip {tip} (bound {bound})");
    Ok(())
}

/// - Height = zingod's own served tip (bracketed: the live tip moves)
/// - Chain, Sapling activation, consensus branch = zebra's
pub async fn lightd_info_is_zebras(
    zebra: &ZebraValidator,
    zingod: &ZingodIndexer,
) -> anyhow::Result<()> {
    let before = u64::from(u32::from(zingod.latest_block_height().await?));
    let info = zingod.indexer_info().await?;
    let after = u64::from(u32::from(zingod.latest_block_height().await?));
    let height = info.block_height;
    sync_ensure!((before..=after).contains(&height), "height {height}, served {before}..={after}");

    let truth = zebra.json_rpc().await?.call_value("getblockchaininfo", json!([])).await?;
    let sapling = truth["upgrades"]
        .as_object()
        .and_then(|upgrades| upgrades.values().find(|upgrade| upgrade["name"] == "Sapling"))
        .and_then(|sapling| sapling["activationheight"].as_u64())
        .context("getblockchaininfo: no Sapling activation")?;
    let from_zebra = (
        truth["chain"].as_str().context("getblockchaininfo: no chain")?,
        sapling,
        truth["consensus"]["chaintip"].as_str().context("getblockchaininfo: no branch")?,
    );
    let from_zingod = (
        info.chain_name.as_str(),
        info.sapling_activation_height,
        info.consensus_branch_id.as_str(),
    );
    sync_ensure!(
        from_zingod == from_zebra,
        "(chain, sapling activation, branch)\n  zingod: {from_zingod:?}\n  zebra: {from_zebra:?}"
    );
    Ok(())
}

// ── at completion: shielded data ──────────────────────────────────────────────────────────────

/// - Whole list per pool
/// - One side answering while the other refuses = disagreement
pub async fn subtree_roots_are_zebras(
    zebra: &ZebraValidator,
    zingod: &ZingodIndexer,
) -> anyhow::Result<()> {
    let reference = reference(zebra).await?;
    for (protocol, pool) in [
        (ShieldedProtocol::Sapling, "sapling"),
        (ShieldedProtocol::Orchard, "orchard"),
        (ShieldedProtocol::Ironwood, "ironwood"),
    ] {
        let served = zingod.get_subtree_roots(0, protocol, 0).await;
        let (served, truth) = match (served, reference.subtree_roots(pool).await) {
            (Ok(served), Ok(truth)) => (served, truth),
            (Err(_), Err(_)) => continue,
            (Ok(s), Err(e)) => sync_fail!("{pool}: zingod has {}, zebra refused: {e}", s.len()),
            (Err(e), Ok(t)) => sync_fail!("{pool}: zebra has {}, zingod refused: {e}", t.len()),
        };
        let differing = served.iter().zip(&truth).enumerate().find(|(_, (s, t))| s != t);
        if let Some((i, (s, t))) = differing {
            let at = t.completing_block_height as u32;
            sync_fail!(at = at, "{pool} subtree {i}\n  zingod: {s:?}\n  zebra: {t:?}");
        }
        let (ours, theirs) = (served.len(), truth.len());
        sync_ensure!(ours == theirs, "{pool} subtrees: zingod {ours}, zebra {theirs}");
    }
    Ok(())
}

/// Block + tree state at every [`ladder`] height, fees recomputed from zebra
pub async fn ladder_blocks_and_trees_are_zebras(
    zebra: &ZebraValidator,
    zingod: &ZingodIndexer,
) -> anyhow::Result<()> {
    let client = zebra.json_rpc().await?;
    let reference = Zebra::new(client.clone());
    let top = comparable_top(zebra, zingod).await?;
    for at in ladder(top, &activation_heights(&client, Activations::ActiveAndPending).await?) {
        let height = BlockHeight::from_u32(at);
        let served = match zingod.get_tree_state(height).await {
            Ok(served) => served,
            Err(e) => sync_fail!(at = at, "zingod GetTreeState: {e}"),
        };
        if let Some(diff) = tree_state_diff(&reference.tree_state(at).await?, &served) {
            sync_fail!(at = at, "tree state: {diff}");
        }
        let served = match zingod.get_block(height).await {
            Ok(served) => served,
            Err(e) => sync_fail!(at = at, "zingod GetBlock: {e}"),
        };
        let truth = reference.compact_block(at, Fees::Checked).await?;
        if let Some(diff) = block_diff(&truth, &served) {
            sync_fail!(at = at, "block: {diff}");
        }
    }
    Ok(())
}

/// - `1..=top` ascending: both ends, every activation ±1, geometric steps back from `top`
/// - Steps nearest `top` > durable extent → non-finalized state answers too
fn ladder(top: u32, activations: &[u64]) -> Vec<u32> {
    let mut ladder = vec![1, top];
    for &at in activations {
        let at = at as u32;
        ladder.extend([at.saturating_sub(1), at, at + 1]);
    }
    let mut back = 1;
    while back < top {
        ladder.push(top - back);
        back = back.saturating_mul(4);
    }
    ladder.retain(|height| (1..=top).contains(height));
    ladder.sort_unstable();
    ladder.dedup();
    ladder
}

/// - `GetBlockRange` over `SEAM_BLOCKS` each side of the durable tip: every height, in order
/// - Shielded data = zebra's (fees as served: `ladder_blocks_and_trees_are_zebras` checks them)
pub async fn block_range_across_the_seam_is_zebras(
    zebra: &ZebraValidator,
    zingod: &ZingodIndexer,
) -> anyhow::Result<()> {
    let reference = reference(zebra).await?;
    let durable = zingod.finalized_height(ZingodIndex::CompactBlock).await?;
    let durable = durable.context("compact-block index published no durable extent")?;
    let top = comparable_top(zebra, zingod).await?;
    let (start, end) = (durable - SEAM_BLOCKS, (durable + SEAM_BLOCKS).min(top));
    let range = zingod.get_block_range(BlockHeight::from_u32(start), BlockHeight::from_u32(end));
    let blocks = match range.await {
        Ok(blocks) => blocks,
        Err(e) => sync_fail!(at = start, "zingod GetBlockRange({start}, {end}): {e}"),
    };
    let heights: Vec<u64> = blocks.iter().map(|block| block.height).collect();
    let expected: Vec<u64> = (u64::from(start)..=u64::from(end)).collect();
    sync_ensure!(
        at = start,
        heights == expected,
        "GetBlockRange({start}, {end}) streamed heights {heights:?}"
    );
    for served in &blocks {
        let at = served.height as u32;
        let truth = shielded(reference.compact_block(at, Fees::AsServed(served)).await?);
        if let Some(diff) = block_diff(&truth, served) {
            sync_fail!(at = at, "block: {diff}");
        }
    }
    Ok(())
}

// ── at completion: mempool ────────────────────────────────────────────────────────────────────

/// - One `MEMPOOL_READ` of `GetMempoolStream`, judged only if no tip moved (block = stream end)
/// - Held by zebra before + after the read → streamed → held by zebra before or after
pub async fn mempool_stream_is_zebras(
    zebra: &ZebraValidator,
    zingod: &ZingodIndexer,
) -> anyhow::Result<()> {
    let reference = reference(zebra).await?;
    let tips_before = tips(zebra, zingod).await?;
    let before = zebra_mempool(&reference).await?;
    let (streamed, ended) = read_mempool_stream(zingod).await?;
    let after = zebra_mempool(&reference).await?;
    let tips_after = tips(zebra, zingod).await?;
    sync_ensure!(
        tips_after == tips_before,
        "tips moved during the read: {tips_before:?} -> {tips_after:?}"
    );
    sync_ensure!(!ended, "GetMempoolStream ended with no new block at {tips_after:?}");

    let mut held = BTreeSet::new();
    for txid in before.intersection(&after) {
        match reference.raw_transaction(txid).await {
            Ok(raw) => held.insert(raw),
            Err(e) => sync_fail!("zebra getrawtransaction {txid} (evicted?): {e}"),
        };
    }
    let missing = held.difference(&streamed).count();
    sync_ensure!(
        missing == 0,
        "{missing} of {} txs zebra held throughout never streamed",
        held.len()
    );

    let mut known = held;
    for txid in before.symmetric_difference(&after) {
        if let Ok(raw) = reference.raw_transaction(txid).await {
            known.insert(raw);
        }
    }
    let phantom = streamed.difference(&known).count();
    sync_ensure!(phantom == 0, "{phantom} of {} streamed txs zebra never held", streamed.len());
    Ok(())
}

/// Txids zebra's mempool holds now
async fn zebra_mempool(reference: &Zebra) -> anyhow::Result<BTreeSet<String>> {
    match reference.mempool().await {
        Ok(listed) => Ok(listed.into_iter().collect()),
        Err(e) => sync_fail!("zebra getrawmempool (mempool still off?): {e}"),
    }
}

/// Raw transactions streamed within `MEMPOOL_READ`, and whether zingod ended the stream
async fn read_mempool_stream(zingod: &ZingodIndexer) -> anyhow::Result<(BTreeSet<Vec<u8>>, bool)> {
    let opened = zingod.grpc_client().await?.raw().get_mempool_stream(Empty {}).await;
    let mut stream = match opened {
        Ok(response) => response.into_inner(),
        // refusal = no trusted validator at the verified tip yet (end of a catch-up)
        Err(status) => sync_fail!("zingod GetMempoolStream refused: {status}"),
    };
    let until = tokio::time::Instant::now() + MEMPOOL_READ;
    let mut streamed = BTreeSet::new();
    loop {
        match tokio::time::timeout_at(until, stream.message()).await {
            Err(_) => return Ok((streamed, false)),
            Ok(Ok(Some(tx))) => streamed.insert(tx.data),
            Ok(Ok(None)) => return Ok((streamed, true)),
            Ok(Err(status)) => sync_fail!("zingod GetMempoolStream: {status}"),
        };
    }
}

// ── at completion: transparent ────────────────────────────────────────────────────────────────

/// (display-hex txid, output index, zatoshis, height)
type Utxo = (String, u64, i64, u64);
/// One side's answers for an address: unspent outputs (sorted) read first, then its balance, read
/// with that side's tip somewhere in `balance_tips`
struct Holdings {
    utxos: Vec<Utxo>,
    balance: i64,
    balance_tips: RangeInclusive<u32>,
}

/// Zebra's blocks above `pinned`: height each outpoint was spent at + every (address, output) paid
struct Moves {
    pinned: u32,
    spent: BTreeMap<(String, u64), u64>,
    paid: Vec<(String, Utxo)>,
}

impl Moves {
    /// `address`'s unspent outputs as of `height` (>= `pinned`), from a side's `read`
    ///
    /// - `read` = trusted up to `pinned` only (taken at an unknown tip above it)
    /// - above `pinned` = zebra's blocks: receives added, spends removed
    fn unspent_at(&self, address: &str, read: &[Utxo], height: u32) -> Vec<Utxo> {
        let height = u64::from(height);
        let below = read.iter().filter(|utxo| utxo.3 <= u64::from(self.pinned));
        let paid = self.paid.iter().filter(|(to, utxo)| to == address && utxo.3 <= height);
        let mut unspent: Vec<Utxo> = below
            .chain(paid.map(|(_, utxo)| utxo))
            .filter(|utxo| {
                let spent = self.spent.get(&(utxo.0.clone(), utxo.1));
                spent.is_none_or(|at| *at > height)
            })
            .cloned()
            .collect();
        unspent.sort_unstable();
        unspent
    }

    /// `address`'s balance at each tip a balance read may have been answered at
    fn balances(&self, address: &str, holdings: &Holdings) -> Vec<i64> {
        let at = |tip| self.unspent_at(address, &holdings.utxos, tip).iter().map(|u| u.2).sum();
        holdings.balance_tips.clone().map(at).collect()
    }
}

/// - Balance + every utxo of the coinbase recipients: each active upgrade's first block + near tip
/// - Utxos compared as of one height: both reads settled to `top` by zebra's blocks above the pin
///   (a live address gains or spends an output between the two reads)
/// - Balance = the settled utxos' sum at the tip it was read at
pub async fn coinbase_balances_are_zebras(
    zebra: &ZebraValidator,
    zingod: &ZingodIndexer,
) -> anyhow::Result<()> {
    let client = zebra.json_rpc().await?;
    let pinned = comparable_top(zebra, zingod).await?;
    let mut heights = activation_heights(&client, Activations::Active).await?;
    heights.push(u64::from(pinned));
    let addresses = coinbase_recipients(&client, &heights).await?;
    anyhow::ensure!(!addresses.is_empty(), "no transparent coinbase recipient found");

    let mut read = Vec::new();
    for address in &addresses {
        let ours = zingod_holdings(zingod, address).await?;
        let theirs = zebra_holdings(zebra, &client, address).await?;
        read.push((address, ours, theirs));
    }
    let tips = read.iter().flat_map(|(_, ours, theirs)| [&ours.balance_tips, &theirs.balance_tips]);
    let top = tips.map(|tips| *tips.end()).max().unwrap_or(pinned);
    let moves = moves_above(zebra, &client, pinned, top).await?;

    for (address, ours, theirs) in &read {
        let ours_at_top = moves.unspent_at(address, &ours.utxos, top);
        let theirs_at_top = moves.unspent_at(address, &theirs.utxos, top);
        let utxo = ours_at_top.iter().zip(&theirs_at_top).find(|(s, t)| s != t);
        sync_ensure!(
            at = top,
            ours_at_top == theirs_at_top,
            "{address}: utxos received by {pinned}, unspent at {top}: zingod {} zebra {}; first \
             differing (zingod, zebra) {utxo:?}",
            ours_at_top.len(),
            theirs_at_top.len()
        );
        let expected = moves.balances(address, theirs);
        anyhow::ensure!(
            expected.contains(&theirs.balance),
            "{address}: zebra's balance {} is not its own utxos' sum at tips {:?}: {expected:?}",
            theirs.balance,
            theirs.balance_tips
        );
        let expected = moves.balances(address, ours);
        sync_ensure!(
            at = *ours.balance_tips.end(),
            expected.contains(&ours.balance),
            "{address}: zingod balance {} vs its utxos' sum at served tips {:?}: {expected:?}",
            ours.balance,
            ours.balance_tips
        );
    }
    Ok(())
}

/// Zebra's blocks `pinned + 1 ..= top`, once its tip reaches `top` (zingod's can lead by a poll)
async fn moves_above(
    zebra: &ZebraValidator,
    client: &JsonRpcClient,
    pinned: u32,
    top: u32,
) -> anyhow::Result<Moves> {
    let mut tip = u32::from(zebra.chain_height().await?);
    for _ in 0..TIP_CATCHUP_ATTEMPTS {
        if tip >= top {
            break;
        }
        tokio::time::sleep(TIP_CATCHUP_POLL).await;
        tip = u32::from(zebra.chain_height().await?);
    }
    anyhow::ensure!(tip >= top, "zebra at {tip}, still below zingod's served {top}");

    let mut moves = Moves { pinned, spent: BTreeMap::new(), paid: Vec::new() };
    for height in pinned + 1..=top {
        let block = client.call_value("getblock", json!([height.to_string(), 2])).await;
        let block = block.with_context(|| format!("zebra getblock {height}"))?;
        let txs = block["tx"].as_array();
        for tx in txs.with_context(|| format!("zebra getblock {height}: no tx"))? {
            let txid = tx["txid"].as_str();
            let txid = txid.with_context(|| format!("zebra getblock {height}: tx without txid"))?;
            for input in tx["vin"].as_array().into_iter().flatten() {
                // coinbase input: neither field
                if let (Some(spent), Some(index)) = (input["txid"].as_str(), input["vout"].as_u64())
                {
                    moves.spent.insert((spent.to_owned(), index), u64::from(height));
                }
            }
            for output in tx["vout"].as_array().into_iter().flatten() {
                let paid =
                    || format!("zebra getblock {height}: {txid} output without n + valueZat");
                let index = output["n"].as_u64().with_context(paid)?;
                let zats = output["valueZat"].as_i64().with_context(paid)?;
                let to = output["scriptPubKey"]["addresses"].as_array().into_iter().flatten();
                for address in to.filter_map(Value::as_str) {
                    let utxo = (txid.to_owned(), index, zats, u64::from(height));
                    moves.paid.push((address.to_owned(), utxo));
                }
            }
        }
    }
    Ok(moves)
}

/// Transparent addresses the coinbase at each of `heights` pays, deduplicated
async fn coinbase_recipients(
    client: &JsonRpcClient,
    heights: &[u64],
) -> anyhow::Result<Vec<String>> {
    let mut addresses = Vec::new();
    for at in heights {
        let block = client.call_value("getblock", json!([at.to_string(), 2])).await;
        let block = block.with_context(|| format!("zebra getblock {at}"))?;
        let coinbase = block["tx"][0]["vout"].as_array();
        let coinbase =
            coinbase.with_context(|| format!("zebra getblock {at}: no coinbase vout"))?;
        addresses.extend(coinbase.iter().filter_map(|output| {
            let key = &output["scriptPubKey"];
            key["addresses"][0].as_str().or(key["address"].as_str()).map(str::to_owned)
        }));
    }
    addresses.sort_unstable();
    addresses.dedup();
    Ok(addresses)
}

async fn zingod_holdings(zingod: &ZingodIndexer, address: &str) -> anyhow::Result<Holdings> {
    let from = BlockHeight::from_u32(0);
    let listed = match zingod.get_address_utxos_stream(vec![address.to_owned()], from, 0).await {
        Ok(listed) => listed,
        Err(e) => sync_fail!("zingod GetAddressUtxosStream({address}): {e}"),
    };
    let mut utxos: Vec<Utxo> = listed
        .iter()
        .map(|u| {
            // protocol order → zebra's display hex
            let txid = u.txid.iter().rev().map(|b| format!("{b:02x}")).collect();
            (txid, u.index as u64, u.value_zat, u.height)
        })
        .collect();
    utxos.sort_unstable();
    let before = u32::from(zingod.latest_block_height().await?);
    let balance = match zingod.get_taddress_balance(vec![address.to_owned()]).await {
        Ok(balance) => i64::from(balance),
        Err(e) => sync_fail!("zingod GetTaddressBalance({address}): {e}"),
    };
    let after = u32::from(zingod.latest_block_height().await?);
    Ok(Holdings { utxos, balance, balance_tips: before..=after })
}

/// `getaddressutxos` paged by height (zebra's cap = `ZEBRA_UTXO_PAGE` matches a call)
async fn zebra_holdings(
    zebra: &ZebraValidator,
    client: &JsonRpcClient,
    address: &str,
) -> anyhow::Result<Holdings> {
    let mut utxos = Vec::new();
    let mut start = 0;
    loop {
        let page = json!([{
            "addresses": [address],
            "startHeight": start,
            "maxEntries": ZEBRA_UTXO_PAGE,
        }]);
        let paged = || format!("zebra getaddressutxos {address} from height {start}");
        let page = client.call_value("getaddressutxos", page).await.with_context(paged)?;
        let page = page.as_array().with_context(paged)?;
        let page = page.iter().map(zebra_utxo).collect::<anyhow::Result<Vec<Utxo>>>()?;
        let full = page.len() == ZEBRA_UTXO_PAGE;
        let Some(&(_, _, _, last)) = page.last().filter(|_| full) else {
            utxos.extend(page);
            break;
        };
        anyhow::ensure!(
            last > start,
            "{address}: height {last} alone fills a zebra page of {ZEBRA_UTXO_PAGE}"
        );
        // full page: last height may be cut short → refetched whole as the next start
        utxos.extend(page.into_iter().filter(|utxo| utxo.3 < last));
        start = last;
    }
    utxos.sort_unstable();
    let before = u32::from(zebra.chain_height().await?);
    let selector = json!([{ "addresses": [address] }]);
    let balance = client.call_value("getaddressbalance", selector).await;
    let balance = balance.with_context(|| format!("zebra getaddressbalance {address}"))?;
    let balance = balance["balance"].as_i64();
    let balance =
        balance.with_context(|| format!("zebra getaddressbalance {address}: no balance"))?;
    let after = u32::from(zebra.chain_height().await?);
    Ok(Holdings { utxos, balance, balance_tips: before..=after })
}

fn zebra_utxo(utxo: &Value) -> anyhow::Result<Utxo> {
    Ok((
        utxo["txid"].as_str().context("utxo: no txid")?.to_owned(),
        utxo["outputIndex"].as_u64().context("utxo: no outputIndex")?,
        utxo["satoshis"].as_i64().context("utxo: no satoshis")?,
        utxo["height"].as_u64().context("utxo: no height")?,
    ))
}

// ── at completion: files ──────────────────────────────────────────────────────────────────────

/// - `zingod verify` clean for every index
/// - Verified heights > each durable extent read beforehand (files only grow)
pub async fn index_files_verify_clean(
    zingod: &ZingodIndexer,
    timeout: Duration,
) -> anyhow::Result<()> {
    let mut floors = Vec::new();
    for ix in ZingodIndex::ALL {
        let Some(floor) = zingod.finalized_height(ix).await? else {
            sync_fail!("{ix:?} never published a durable extent");
        };
        floors.push((ix, floor));
    }
    let output = zingod.exec(&["zingod", "verify"], timeout).await?;
    let report: Value = serde_json::from_str(&output.stdout).with_context(|| {
        format!("zingod verify (exit {:?}): no JSON\nstderr: {}", output.status, output.stderr)
    })?;
    sync_ensure!(
        output.success() && report["clean"] == json!(true),
        "zingod verify: corruption\n{report:#}\nstderr: {}",
        output.stderr
    );
    for (ix, floor) in floors {
        let heights = report[ix.label()]["heights"].as_u64();
        sync_ensure!(
            at = floor,
            heights.is_some_and(|heights| heights > u64::from(floor)),
            "verify saw {ix:?} commit {heights:?} heights, durable reached {floor}"
        );
    }
    Ok(())
}

// ── shared reads ──────────────────────────────────────────────────────────────────────────────

/// `fetched` = the phase's height; newest = highest active upgrade's first block, per zebra
pub async fn fetched_past_the_newest_activation(
    fetched: u32,
    zebra: &ZebraValidator,
) -> anyhow::Result<bool> {
    let heights = activation_heights(&zebra.json_rpc().await?, Activations::Active).await?;
    let newest = heights.into_iter().max().context("getblockchaininfo: no active upgrade")?;
    Ok(u64::from(fetched) > newest)
}

enum Activations {
    Active,
    ActiveAndPending,
}

async fn activation_heights(
    client: &JsonRpcClient,
    which: Activations,
) -> anyhow::Result<Vec<u64>> {
    let info = client.call_value("getblockchaininfo", json!([])).await?;
    let upgrades = info["upgrades"].as_object().context("getblockchaininfo: no upgrades")?;
    let wanted = |upgrade: &&Value| match which {
        Activations::Active => upgrade["status"] == "active",
        Activations::ActiveAndPending => true,
    };
    let height = |upgrade: &Value| upgrade["activationheight"].as_u64();
    Ok(upgrades.values().filter(wanted).filter_map(height).collect())
}

async fn reference(zebra: &ZebraValidator) -> anyhow::Result<Zebra> {
    Ok(Zebra::new(zebra.json_rpc().await?))
}

/// (zingod's served tip, zebra's tip)
async fn tips(zebra: &ZebraValidator, zingod: &ZingodIndexer) -> anyhow::Result<(u32, u32)> {
    let served = u32::from(zingod.latest_block_height().await?);
    Ok((served, u32::from(zebra.chain_height().await?)))
}

/// Highest height both sides hold that a reorg is unlikely to replace
async fn comparable_top(zebra: &ZebraValidator, zingod: &ZingodIndexer) -> anyhow::Result<u32> {
    let (served, tip) = tips(zebra, zingod).await?;
    Ok(served.min(tip) - REORG_MARGIN)
}

/// zingod `Unavailable` = index with nothing committed yet (retry, not a wrong answer)
fn not_serving_yet(error: &RpcError) -> bool {
    error.grpc_code() == Some(tonic::Code::Unavailable)
}
