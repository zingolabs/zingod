//! Mainnet light-wallet index: built from empty over a frozen chain, then held to zebra at its pin
//!
//! - zebra = optimized fork (`elicbarbieri/zebra` `perf/indexer-block-range-v7`: v7.0.0 + lazy point
//!   decompression, stored-bytes `GetBlockRange`), restored at `NU7_MAINNET`, peerless (serves its
//!   pin, downloads + verifies nothing) → build time = zingod's alone
//! - `index`: blocks over zebrad's indexer gRPC (`validator_client = "grpc"`), the rest over
//!   JSON-RPC; at completion (at rest on the pin) each index held to zebra + `zingod verify`
//! - Throughout: every 5 s the durable tip's block + trees vs zebra; durable extents never shrink
//!
//! `ztest sync start zingod_index_construction`

use std::cell::Cell;
use std::num::NonZeroU32;
use std::time::Duration;

use anyhow::Context as _;
use serde_json::{json, Value};
use ztest::loadtest::reference::{block_diff, shielded, tree_state_diff, Fees, Zebra};
use ztest::prelude::*;
use ztest::snapshots::NU7_MAINNET;
use ztest::sync::Severity::Fatal;
use ztest::sync::{hours, mins, secs, Op, OpSet, SyncOutcome, SyncRunner};
use ztest::{sync_ensure, sync_fail};

// ── topology ──────────────────────────────────────────────────────────────────────────────────

/// Peerless zebrad = block reads + RocksDB (nothing downloads or verifies)
const ZEBRA_CORES: u64 = 2;
/// UNMEASURED: compact-block + tree-state + transparent files for the whole chain
const INDEX_DISK_GIB: u64 = 160;
/// Set on zingod, not mirrored from its default
const FINALISED_DEPTH: u32 = 1_000;
/// Ordered stream → throughput = blocks in flight / tail latency
/// - below the header window: 8 per `GetBlockRange` → 32 streams
const FETCH_CONCURRENCY: NonZeroU32 = NonZeroU32::new(256).expect("non-zero");
/// Merges' read + written MiB/s (zingod default 200: the sync pool's NVMe takes more)
const MERGE_MIB_PER_SEC: NonZeroU32 = NonZeroU32::new(300).expect("non-zero");
/// Block streams carried <= this − the poll's 1 − 2 other lanes' reserves (69 >= 32)
/// - gRPC: ceil(72 / 20) = 4 HTTP/2 connections (zebrad admits 20 streams per connection)
/// - ≤ 100: zebra's jsonrpsee server refuses connection 101+ with HTTP 429 (JSON-RPC: the rest)
const VALIDATOR_CONNECTIONS: NonZeroU32 = NonZeroU32::new(72).expect("non-zero");
/// Above any mainnet address (pool payouts hold millions of receives): the oracle holds whole
/// histories to zebra; the budget's own refusal = unit-tested in zingod-index-transparent-address
const MAX_ADDRESS_ROWS: NonZeroU32 = NonZeroU32::new(1_000_000_000).expect("non-zero");

// ── phase windows ─────────────────────────────────────────────────────────────────────────────

const TICK: Duration = secs(15);
const INDEX_CAP: Duration = hours(48);
const READY_WINDOW: Duration = mins(20);
/// First minutes = zebrad opening a 277 GiB state, not indexing
const STALL_WINDOW: Duration = mins(15);
/// Served = pin ahead of the last partial batch below the finalized boundary; UNMEASURED
const TERMINAL_WINDOW: Duration = mins(30);
/// Sequential read of every committed byte against its page checksums
/// - ~7 min for ~85 GB on `zingod_indexv2_construction` (≈ 12 GB/min) → `INDEX_DISK_GIB` full = 13 min
const VERIFY_TIMEOUT: Duration = mins(30);

// ── comparison heights ────────────────────────────────────────────────────────────────────────

/// Each side of the durable extent (files → non-finalized state seam)
const SEAM_BLOCKS: u32 = 50;

const FETCHED_OPS: [Op; 6] = [
    Op::TransparentIn,
    Op::TransparentOut,
    Op::SaplingSpend,
    Op::SaplingOutput,
    Op::OrchardAction,
    Op::IronwoodAction,
];

#[ztest::needs(NU7_MAINNET)]
#[ztest::sync_test(
    name = "zingod_index_construction",
    description = "light-wallet indexes built from empty over a frozen mainnet chain, then held to zebra at its pin",
    subject = indexer,
    timeout = "60h",
    qos = sync,
    footprint = "12c/20Gi",
    tags = ["mainnet", "zingod", "index", "light-wallet", "nu7", "frozen-chain"],
)]
async fn zingod_index_construction(run: SyncRunner) -> SyncOutcome {
    let topology = run.topology(|t| {
        t.set_ready_timeout(READY_WINDOW);
        let zebra = t.add_validator(
            dev!(
                Validator::Zebrad,
                git = "https://github.com/elicbarbieri/zebra.git",
                rev = "542944a22850628bd1862911c597704aef4f5671",
                dockerfile = "docker/Dockerfile",
                version = "7.0.0"
            )
            .indexer()
            .snapshot(NU7_MAINNET)
            .resources(Cpu::cores(ZEBRA_CORES), Mem::gib(10)),
        );
        let zingod = t.add_indexer(
            dev!(Indexer::Zingod, "../../Dockerfile", context = "../..")
                .snapshot(NU7_MAINNET)
                .finalised_depth(FINALISED_DEPTH)
                .fetch_concurrency(FETCH_CONCURRENCY)
                .lsm_merge_mib_per_sec(MERGE_MIB_PER_SEC)
                .validator_max_connections(VALIDATOR_CONNECTIONS)
                .validator_client(ValidatorClient::Grpc)
                .max_address_rows(MAX_ADDRESS_ROWS)
                .disk(Disk::gib(INDEX_DISK_GIB))
                .resources(Cpu::cores(10), Mem::gib(10)),
        );
        (zebra, zingod)
    });
    let mut run = match topology.await {
        Ok(run) => run,
        Err(e) => return e.into(),
    };
    let pin = run.chain().tip_height;

    // ── throughout ────────────────────────────────────────────────────────────────────────────

    // Peerless → nothing may move zebra: every comparison below reads one fixed chain
    run.throughout().always("validator_holds_the_pin", Fatal).every(secs(30)).check(
        async move |_, (zebra, _)| {
            let tip = u32::from(zebra.chain_height().await?);
            sync_ensure!(tip == pin, "zebra serves {tip}, restored at {pin}");
            Ok(())
        },
    );
    // Durable = survived an fsync → no reorg, reset or restart takes it back
    let durable = Cell::new([None::<u32>; ZingodIndex::ALL.len()]);
    run.throughout().always("durable_extents_never_shrink", Fatal).every(secs(30)).check(
        async move |_, (_, zingod)| {
            let mut seen = durable.get();
            for (ix, last) in ZingodIndex::ALL.into_iter().zip(&mut seen) {
                let Some(now) = zingod.finalized_height(ix).await? else { continue };
                sync_ensure!(last.is_none_or(|was| now >= was), "{ix:?} shrank {last:?} -> {now}");
                *last = Some(now);
            }
            durable.set(seen);
            Ok(())
        },
    );
    // Durable = finalized → answered mid-build too: ~1 height per 5 s sampled across the whole chain
    run.throughout().always("committed_tree_states_are_zebras", Fatal).every(secs(5)).check(
        async |_, (zebra, zingod)| {
            let Some(at) = zingod.finalized_height(ZingodIndex::TreeState).await? else {
                return Ok(());
            };
            let served = match zingod.get_tree_state(BlockHeight::from_u32(at)).await {
                Ok(served) => served,
                // nothing served yet (an index uncommitted): retry, not a wrong answer
                Err(e) if e.grpc_code() == Some(tonic::Code::Unavailable) => return Ok(()),
                Err(e) => sync_fail!(at = at, "zingod GetTreeState: {e}"),
            };
            let truth = Zebra::new(zebra.json_rpc().await?).tree_state(at).await?;
            if let Some(diff) = tree_state_diff(&truth, &served) {
                sync_fail!(at = at, "tree state: {diff}");
            }
            Ok(())
        },
    );
    run.throughout().always("committed_blocks_are_zebras", Fatal).every(secs(5)).check(
        async |_, (zebra, zingod)| {
            let Some(at) = zingod.finalized_height(ZingodIndex::CompactBlock).await? else {
                return Ok(());
            };
            let served = match zingod.get_block(BlockHeight::from_u32(at)).await {
                Ok(served) => served,
                // nothing served yet (an index uncommitted): retry, not a wrong answer
                Err(e) if e.grpc_code() == Some(tonic::Code::Unavailable) => return Ok(()),
                Err(e) => sync_fail!(at = at, "zingod GetBlock: {e}"),
            };
            let reference = Zebra::new(zebra.json_rpc().await?);
            if let Some(diff) =
                block_diff(&reference.compact_block(at, Fees::Checked).await?, &served)
            {
                sync_fail!(at = at, "block: {diff}");
            }
            Ok(())
        },
    );
    run.throughout().at_completion("no_restart", Fatal).check(async |s, _| {
        sync_ensure!(s.restarts() == 0, "{} restarts (nothing here kills a pod)", s.restarts());
        Ok(())
    });

    // ── index ─────────────────────────────────────────────────────────────────────────────────

    let index = run.phase("index", async |(_, zingod)| Ok(zingod.clone()));
    index.tick(TICK).timeout(INDEX_CAP).requires_work(OpSet::of(&FETCHED_OPS));

    index
        .eventually("index_advances", Fatal)
        .window(STALL_WINDOW)
        .check(async |s, _| Ok(s.progressed_within(STALL_WINDOW)));
    index.sometimes("fetched_past_the_newest_activation").check(async |s, (zebra, _)| {
        let info = zebra.json_rpc().await?.call_value("getblockchaininfo", json!([])).await?;
        let upgrades = info["upgrades"].as_object().context("getblockchaininfo: no upgrades")?;
        let newest = upgrades
            .values()
            .filter(|upgrade| upgrade["status"] == "active")
            .filter_map(|upgrade| upgrade["activationheight"].as_u64())
            .max()
            .context("getblockchaininfo: no active upgrade")?;
        Ok(u64::from(s.height()) > newest)
    });

    index.at_completion("every_index_serves", Fatal).within(TERMINAL_WINDOW).check(
        async |_, (_, zingod)| {
            for ix in ZingodIndex::ALL {
                let synced = zingod.synced(ix).await?;
                sync_ensure!(synced == Some(true), "{ix:?} not serving: synced = {synced:?}");
            }
            Ok(())
        },
    );
    // Lower than `pin - FINALISED_DEPTH` = a partial batch left unwritten at the bulk→tip transition
    index.at_completion("at_rest_on_the_pin", Fatal).within(TERMINAL_WINDOW).check(
        async move |_, (_, zingod)| {
            let served = u32::from(zingod.latest_block_height().await?);
            let mut durable = Vec::new();
            for ix in ZingodIndex::ALL {
                durable.push((ix, zingod.finalized_height(ix).await?));
            }
            let floor = Some(pin - FINALISED_DEPTH);
            let want: Vec<_> = ZingodIndex::ALL.into_iter().map(|ix| (ix, floor)).collect();
            sync_ensure!(served == pin, "zingod serves {served}, pin {pin}");
            sync_ensure!(durable == want, "durable extents\n  got:  {durable:?}\n  want: {want:?}");
            Ok(())
        },
    );
    // Chain from zingod's config, height = its own served tip; activation + branch from zebra
    index.at_completion("lightd_info_is_zebras", Fatal).check(async move |_, (zebra, zingod)| {
        let info = zingod.indexer_info().await?;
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
            u64::from(pin),
        );
        let from_zingod = (
            info.chain_name.as_str(),
            info.sapling_activation_height,
            info.consensus_branch_id.as_str(),
            info.block_height,
        );
        sync_ensure!(
            from_zingod == from_zebra,
            "(chain, sapling activation, branch, height)\n  zingod: {from_zingod:?}\n  zebra: \
             {from_zebra:?}"
        );
        Ok(())
    });
    // Whole list per pool; one side answering while the other refuses = disagreement
    index.at_completion("subtree_roots_are_zebras", Fatal).check(async |_, (zebra, zingod)| {
        let reference = Zebra::new(zebra.json_rpc().await?);
        for (protocol, pool) in [
            (ShieldedProtocol::Sapling, "sapling"),
            (ShieldedProtocol::Orchard, "orchard"),
            (ShieldedProtocol::Ironwood, "ironwood"),
        ] {
            let (served, truth) = match (
                zingod.get_subtree_roots(0, protocol, 0).await,
                reference.subtree_roots(pool).await,
            ) {
                (Ok(served), Ok(truth)) => (served, truth),
                (Err(_), Err(_)) => continue,
                (Ok(s), Err(e)) => sync_fail!("{pool}: zingod has {}, zebra refused: {e}", s.len()),
                (Err(e), Ok(t)) => sync_fail!("{pool}: zebra has {}, zingod refused: {e}", t.len()),
            };
            if let Some((i, (s, t))) =
                served.iter().zip(&truth).enumerate().find(|(_, (s, t))| s != t)
            {
                let at = t.completing_block_height as u32;
                sync_fail!(at = at, "{pool} subtree {i}\n  zingod: {s:?}\n  zebra: {t:?}");
            }
            let (ours, theirs) = (served.len(), truth.len());
            sync_ensure!(ours == theirs, "{pool} subtrees: zingod {ours}, zebra {theirs}");
        }
        Ok(())
    });
    // Ladder = every activation ±1 (zebra's own schedule), both ends, geometric back from the pin
    // - top `FINALISED_DEPTH` blocks → the non-finalized state answers, not only files
    index.at_completion("ladder_blocks_and_trees_are_zebras", Fatal).check(
        async move |_, (zebra, zingod)| {
            let client = zebra.json_rpc().await?;
            let reference = Zebra::new(client.clone());
            let info = client.call_value("getblockchaininfo", json!([])).await?;
            let upgrades =
                info["upgrades"].as_object().context("getblockchaininfo: no upgrades")?;
            let mut ladder = vec![1, pin];
            for at in upgrades.values().filter_map(|upgrade| upgrade["activationheight"].as_u64()) {
                let at = at as u32;
                ladder.extend([at.saturating_sub(1), at, at + 1]);
            }
            let mut back = 1;
            while back < pin {
                ladder.push(pin - back);
                back = back.saturating_mul(4);
            }
            ladder.retain(|height| (1..=pin).contains(height));
            ladder.sort_unstable();
            ladder.dedup();

            for at in ladder {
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
        },
    );
    // Fees = the ladder's (`Fees::Checked` there)
    index.at_completion("block_range_across_the_seam_is_zebras", Fatal).check(
        async |_, (zebra, zingod)| {
            let reference = Zebra::new(zebra.json_rpc().await?);
            let durable = zingod.finalized_height(ZingodIndex::CompactBlock).await?;
            let durable = durable.context("compact-block index published no durable extent")?;
            let (start, end) = (durable - SEAM_BLOCKS, durable + SEAM_BLOCKS);
            let blocks = match zingod
                .get_block_range(BlockHeight::from_u32(start), BlockHeight::from_u32(end))
                .await
            {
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
        },
    );
    // Coinbase recipients at every activation + the pin = funded addresses spanning every era
    // - Frozen chain → compared directly (no address gains an output mid-read)
    index.at_completion("coinbase_balances_are_zebras", Fatal).check(
        async move |_, (zebra, zingod)| {
            let client = zebra.json_rpc().await?;
            let info = client.call_value("getblockchaininfo", json!([])).await?;
            let upgrades =
                info["upgrades"].as_object().context("getblockchaininfo: no upgrades")?;
            let activations = upgrades
                .values()
                .filter(|upgrade| upgrade["status"] == "active")
                .filter_map(|upgrade| upgrade["activationheight"].as_u64());
            let mut addresses = Vec::new();
            for at in activations.chain([u64::from(pin)]) {
                let block = client.call_value("getblock", json!([at.to_string(), 2])).await?;
                let coinbase =
                    block["tx"][0]["vout"].as_array().context("getblock: no coinbase")?;
                addresses.extend(coinbase.iter().filter_map(|output| {
                    let key = &output["scriptPubKey"];
                    key["addresses"][0].as_str().or(key["address"].as_str()).map(str::to_owned)
                }));
            }
            addresses.sort_unstable();
            addresses.dedup();
            anyhow::ensure!(!addresses.is_empty(), "no transparent coinbase recipient found");

            for address in &addresses {
                let balance = match zingod.get_taddress_balance(vec![address.clone()]).await {
                    Ok(balance) => i64::from(balance),
                    Err(e) => sync_fail!("zingod GetTaddressBalance({address}): {e}"),
                };
                let from = BlockHeight::from_u32(0);
                let utxos = match zingod.get_address_utxos(vec![address.clone()], from, 0).await {
                    Ok(utxos) => utxos,
                    Err(e) => sync_fail!("zingod GetAddressUtxos({address}): {e}"),
                };
                let mut utxos: Vec<(String, u64, i64, u64)> = utxos
                    .iter()
                    .map(|u| {
                        // protocol order → zebra's display hex
                        let txid = u.txid.iter().rev().map(|b| format!("{b:02x}")).collect();
                        (txid, u.index as u64, u.value_zat, u.height)
                    })
                    .collect();
                utxos.sort_unstable();
                let from_zingod = (balance, utxos);

                let selector = json!([{ "addresses": [address] }]);
                let balance = client.call_value("getaddressbalance", selector.clone()).await?;
                let balance = balance["balance"].as_i64().context("getaddressbalance")?;
                let utxos = client.call_value("getaddressutxos", selector).await?;
                let mut utxos = utxos
                    .as_array()
                    .context("getaddressutxos: no list")?
                    .iter()
                    .map(|u| {
                        anyhow::Ok((
                            u["txid"].as_str().context("utxo: no txid")?.to_owned(),
                            u["outputIndex"].as_u64().context("utxo: no outputIndex")?,
                            u["satoshis"].as_i64().context("utxo: no satoshis")?,
                            u["height"].as_u64().context("utxo: no height")?,
                        ))
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                utxos.sort_unstable();
                let from_zebra = (balance, utxos);

                let utxo = from_zingod.1.iter().zip(&from_zebra.1).find(|(s, t)| s != t);
                sync_ensure!(
                    at = pin,
                    from_zingod == from_zebra,
                    "{address}: balance zingod {} zebra {}; utxos zingod {} zebra {}; first \
                     differing (zingod, zebra) {utxo:?}",
                    from_zingod.0,
                    from_zebra.0,
                    from_zingod.1.len(),
                    from_zebra.1.len()
                );
            }
            Ok(())
        },
    );
    // Durable extents read first → the walk (files only grow) must reach at least them
    index.at_completion("index_files_verify_clean", Fatal).check(async |_, (_, zingod)| {
        let mut floors = Vec::new();
        for ix in ZingodIndex::ALL {
            let Some(floor) = zingod.finalized_height(ix).await? else {
                sync_fail!("{ix:?} never published a durable extent");
            };
            floors.push((ix, floor));
        }
        let output = zingod.exec(&["zingod", "verify"], VERIFY_TIMEOUT).await?;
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
    });

    run.run().await
}
