//! `zingod_index_construction` + the light client protocol v2 index (`compact_block_v2`, feature
//! `lcp-v2`): every index built from empty over a frozen chain, then held to zebra at
//! its pin
//!
//! - Same topology, windows and checks as `zingod_index_construction` (a copy: live tests share
//!   no assertions), for a side-by-side construction time
//! - zingod image built with `lcp-v2`, the index enabled by env override
//! - ztest's `ZingodIndex` names no v2 index: its gauges scraped off zingod's exporter here
//! - Throughout: v2's durable extent never shrinks; at completion v2 serves, durable at
//!   compact-block's tip, and `zingod verify` walks it clean
//! - v2 RPCs through `zingod-proto`'s generated `IndexServiceClient`: `GetBlock` = zebra's bytes,
//!   `StreamTip` replays to the pin as `GetBlock`
//!
//! `ztest sync start zingod_indexv2_construction`

use std::cell::Cell;
use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::time::Duration;

use anyhow::Context as _;
use serde_json::{json, Value};
use zingod_proto::proto::lightclient_v2::index_service_client::IndexServiceClient;
use zingod_proto::proto::lightclient_v2::stream_tip_response::Event;
use zingod_proto::proto::lightclient_v2::{
    BlockId, GetBlockRequest, GetServerInfoRequest, StreamTipRequest,
};
use ztest::loadtest::reference::{block_diff, shielded, tree_state_diff, Fees, Zebra};
use ztest::prelude::*;
use ztest::snapshots::NU7_MAINNET;
use ztest::sync::Severity::Fatal;
use ztest::sync::{hours, mins, secs, Op, OpSet, SyncOutcome, SyncRunner};
use ztest::{sync_ensure, sync_fail};

// ── topology ──────────────────────────────────────────────────────────────────────────────────

/// Peerless zebrad = block reads + RocksDB (nothing downloads or verifies)
const ZEBRA_CORES: u64 = 2;
/// UNMEASURED: `zingod_index_construction`'s 160 + compact-block-v2 (≈ compact-block's records
/// less transparent, + tree nodes) + tree-state's odd nodes from level 4
const INDEX_DISK_GIB: u64 = 220;
/// Index name (metric `index` label, `zingod verify` key) + its store under ztest's data dir
const V2_INDEX: &str = "compact_block_v2";
const V2_PATH: &str = "/var/lib/zingod/indexes/compact_block_v2";
/// zingod's exporter read per scrape
const SCRAPE_TIMEOUT: Duration = secs(10);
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
/// - ~7 min for ~85 GB (≈ 12 GB/min) → `INDEX_DISK_GIB` full = 18 min
const VERIFY_TIMEOUT: Duration = mins(30);

// ── comparison heights ────────────────────────────────────────────────────────────────────────

/// Each side of the durable extent (files → non-finalized state seam)
const SEAM_BLOCKS: u32 = 50;
/// Inside the sandblasting range (every pool, ~240 outputs per block)
const SANDBLASTED_HEIGHT: u32 = 2_000_000;
/// Blocks below the pin a `StreamTip` opens at (non-finalized state, inside zingod's recent range)
const STREAM_TIP_REPLAY: u64 = 5;
/// One `StreamTip` event (replayed blocks fetched off zebra by zingod)
const STREAM_TIP_WAIT: Duration = secs(120);
/// Block header layout: version 4 | prev hash 32 | merkle root 32 | commitments 32 | time 4 (LE)
const HEADER_PREV_HASH: std::ops::Range<usize> = 4..36;
const HEADER_TIME: std::ops::Range<usize> = 100..104;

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
    name = "zingod_indexv2_construction",
    description = "light-wallet indexes + the light client protocol v2 compact-block index built from empty over a frozen mainnet chain, then held to zebra at its pin",
    subject = indexer,
    timeout = "60h",
    qos = sync,
    footprint = "12c/20Gi",
    tags = ["mainnet", "zingod", "index", "light-wallet", "nu7", "frozen-chain", "lcp-v2"],
)]
async fn zingod_indexv2_construction(run: SyncRunner) -> SyncOutcome {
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
            dev!(Indexer::Zingod, "../../Dockerfile", context = "../..", features = ["lcp-v2"])
                .env("ZINGOD_CONFIG_INDEX__COMPACT_BLOCK_V2__ENABLED", "true")
                .env("ZINGOD_CONFIG_INDEX__COMPACT_BLOCK_V2__PATH", V2_PATH)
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
    let v2_durable = Cell::new(None::<u32>);
    run.throughout()
        .always("compact_block_v2_durable_extent_never_shrinks", Fatal)
        .every(secs(30))
        .check(async move |_, (_, zingod)| {
            let (Some(now), _) = v2_gauges(zingod).await? else { return Ok(()) };
            let was = v2_durable.get();
            sync_ensure!(was.is_none_or(|was| now >= was), "{V2_INDEX} shrank {was:?} -> {now}");
            v2_durable.set(Some(now));
            Ok(())
        });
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
    index
        .at_completion("compact_block_v2_serves_durable_at_compact_blocks_tip", Fatal)
        .within(TERMINAL_WINDOW)
        .check(async |_, (_, zingod)| {
            let compact = zingod.finalized_height(ZingodIndex::CompactBlock).await?;
            let compact = compact.context("compact-block index published no durable extent")?;
            let (v2, synced) = v2_gauges(zingod).await?;
            sync_ensure!(synced == Some(true), "{V2_INDEX} not serving: synced = {synced:?}");
            let v2 = v2.with_context(|| format!("{V2_INDEX} published no durable extent"))?;
            sync_ensure!(
                at = compact,
                v2 == compact,
                "durable at rest: {V2_INDEX} {v2} vs compact_block {compact}"
            );
            Ok(())
        });
    // Every activation + a sandblasted block + the pin: GetBlock's fields = zebra's consensus bytes
    // - `fee`, `chain_metadata`, `tree_nodes`, `frontiers` (zingod's record, not the bytes): unheld
    index.at_completion("v2_get_block_is_zebras", Fatal).check(async move |_, (zebra, zingod)| {
        let client = zebra.json_rpc().await?;
        let info = client.call_value("getblockchaininfo", json!([])).await?;
        let upgrades = info["upgrades"].as_object().context("getblockchaininfo: no upgrades")?;
        let mut heights: BTreeSet<u32> = upgrades
            .values()
            .filter(|upgrade| upgrade["status"] == "active")
            .filter_map(|upgrade| upgrade["activationheight"].as_u64()?.try_into().ok())
            .collect();
        heights.extend([SANDBLASTED_HEIGHT, pin]);
        let mut v2 = IndexServiceClient::new(v2_channel(zingod).await?);
        for height in heights {
            let response = v2.get_block(GetBlockRequest { height: u64::from(height) }).await;
            let response = match response {
                Ok(response) => response.into_inner(),
                Err(status) => sync_fail!(at = height, "v2 GetBlock({height}): {status:?}"),
            };
            let block = response.block.context("GetBlockResponse: no block")?;
            let raw = client.call_value("getblock", json!([height.to_string(), 0])).await?;
            let raw = unhex(raw.as_str().context("getblock 0: no hex")?)?;
            let listed = client.call_value("getblock", json!([height.to_string(), 1])).await?;
            let hash = listed["hash"].as_str().context("getblock 1: no hash")?;
            let txids: Vec<String> = listed["tx"]
                .as_array()
                .context("getblock 1: no tx")?
                .iter()
                .filter_map(|txid| txid.as_str().map(str::to_owned))
                .collect();
            let display = |internal: &[u8]| {
                internal.iter().rev().map(|b| format!("{b:02x}")).collect::<String>()
            };
            let served_txids: Vec<String> = block.vtx.iter().map(|tx| display(&tx.txid)).collect();
            sync_ensure!(at = height, display(&block.hash) == hash, "v2 GetBlock({height}): hash");
            sync_ensure!(at = height, served_txids == txids, "v2 GetBlock({height}): txids, order");
            let prev_hash = raw.get(HEADER_PREV_HASH).map(display);
            let time = raw.get(HEADER_TIME).and_then(|time| time.try_into().ok());
            let zebra_head = (u64::from(height), prev_hash, time.map(u32::from_le_bytes));
            let head = (block.height, Some(display(&block.prev_hash)), Some(block.time));
            sync_ensure!(
                at = height,
                head == zebra_head,
                "v2 GetBlock({height}) (height, prev hash, time)\n  zingod: {head:?}\n  zebra: \
                 {zebra_head:?}"
            );
            let holds = |parts: &[&[u8]]| {
                let needle = parts.concat();
                !needle.is_empty() && raw.windows(needle.len()).any(|window| window == needle)
            };
            for (position, tx) in block.vtx.iter().enumerate() {
                sync_ensure!(
                    at = height,
                    tx.index == position as u64,
                    "{height} {}: index {} at position {position}",
                    display(&tx.txid),
                    tx.index
                );
                for input in &tx.vin {
                    let prevout = [&input.prevout_txid[..], &input.prevout_index.to_le_bytes()];
                    sync_ensure!(
                        at = height,
                        holds(&prevout),
                        "{height} {}: input {}:{} not in zebra's bytes",
                        display(&tx.txid),
                        display(&input.prevout_txid),
                        input.prevout_index
                    );
                }
                for output in &tx.vout {
                    let script = &output.script_pub_key;
                    let script_len = match script.len() {
                        len @ 0..=0xfc => vec![len as u8],
                        len @ 0xfd..=0xffff => [&[0xfd][..], &(len as u16).to_le_bytes()].concat(),
                        len => [&[0xfe][..], &(len as u32).to_le_bytes()].concat(),
                    };
                    let laid = [&output.value.to_le_bytes()[..], &script_len, script];
                    sync_ensure!(
                        at = height,
                        holds(&laid),
                        "{height} {}: a transparent output of {} zat not in zebra's bytes",
                        display(&tx.txid),
                        output.value
                    );
                }
                for spend in &tx.spends {
                    sync_ensure!(
                        at = height,
                        holds(&[&spend.nf]),
                        "{height} {}: a sapling spend's nullifier not in zebra's bytes",
                        display(&tx.txid)
                    );
                }
                for output in &tx.outputs {
                    let laid = [
                        &output.cv[..],
                        &output.cmu,
                        &output.ephemeral_key,
                        &output.enc_ciphertext,
                        &output.out_ciphertext,
                    ];
                    sync_ensure!(
                        at = height,
                        holds(&laid),
                        "{height} {}: a sapling output not in zebra's bytes",
                        display(&tx.txid)
                    );
                }
                for action in tx.actions.iter().chain(&tx.ironwood_actions) {
                    let head = [&action.cv_net[..], &action.nullifier];
                    let note = [
                        &action.cmx[..],
                        &action.ephemeral_key,
                        &action.enc_ciphertext,
                        &action.out_ciphertext,
                    ];
                    sync_ensure!(
                        at = height,
                        holds(&head) && holds(&note),
                        "{height} {}: an action not in zebra's bytes",
                        display(&tx.txid)
                    );
                }
            }
        }
        Ok(())
    });
    // From `STREAM_TIP_REPLAY` below the pin: consecutive blocks through it, each = GetBlock's
    index.at_completion("v2_stream_tip_replays_to_the_pin_as_get_block", Fatal).check(
        async move |_, (_, zingod)| {
            let mut v2 = IndexServiceClient::new(v2_channel(zingod).await?);
            let info = v2.get_server_info(GetServerInfoRequest {}).await;
            let info = info.map_err(|status| anyhow::anyhow!("GetServerInfo: {status:?}"))?;
            let tip = info.into_inner().tip.context("GetServerInfo: no tip")?;
            sync_ensure!(
                tip.height == u64::from(pin),
                "GetServerInfo tip {}, pin {pin}",
                tip.height
            );
            let from = tip.height - STREAM_TIP_REPLAY;
            let named = v2.get_block(GetBlockRequest { height: from }).await;
            let named = named.map_err(|status| anyhow::anyhow!("GetBlock({from}): {status:?}"))?;
            let named = named.into_inner().block;
            let hash = named.with_context(|| format!("GetBlock({from}): no block"))?.hash;
            let request = StreamTipRequest { from: Some(BlockId { height: from, hash }) };
            let mut stream = match v2.stream_tip(request).await {
                Ok(stream) => stream.into_inner(),
                Err(status) => sync_fail!("v2 StreamTip({from}): {status:?}"),
            };
            let display = |internal: &[u8]| {
                internal.iter().rev().map(|b| format!("{b:02x}")).collect::<String>()
            };
            let mut next = from + 1;
            while next <= tip.height {
                let event = tokio::time::timeout(STREAM_TIP_WAIT, stream.message()).await;
                let event = event.context("StreamTip: no event within the wait")?;
                let event = match event {
                    Ok(Some(event)) => event,
                    Ok(None) => sync_fail!("StreamTip ended before {next}"),
                    Err(status) => sync_fail!("StreamTip: {status:?}"),
                };
                let streamed = match event.event {
                    Some(Event::Block(block)) => Ok(block),
                    Some(Event::Rollback(to)) => Err(format!("rollback to {}", to.height)),
                    Some(Event::MempoolAdd(tx)) => {
                        Err(format!("mempool_add {}", display(&tx.txid)))
                    }
                    Some(Event::MempoolRemove(txid)) => {
                        Err(format!("mempool_remove {}", display(&txid)))
                    }
                    Some(Event::Tip(tip)) => Err(format!("tip {}", tip.height)),
                    None => Err("an event of no known kind".to_owned()),
                };
                let block = match streamed {
                    Ok(block) => block,
                    Err(other) => {
                        sync_fail!(at = next as u32, "StreamTip: {other} before block {next}")
                    }
                };
                sync_ensure!(
                    at = next as u32,
                    block.height == next,
                    "StreamTip: block {} for {next}",
                    block.height
                );
                let fetched = v2.get_block(GetBlockRequest { height: next }).await;
                let fetched =
                    fetched.map_err(|status| anyhow::anyhow!("GetBlock({next}): {status:?}"))?;
                let fetched = fetched.into_inner().block;
                let fetched = fetched.with_context(|| format!("GetBlock({next}): no block"))?;
                let differing: Vec<String> = [
                    ("height", fetched.height == block.height),
                    ("hash", fetched.hash == block.hash),
                    ("prev_hash", fetched.prev_hash == block.prev_hash),
                    ("time", fetched.time == block.time),
                    ("chain_metadata", fetched.chain_metadata == block.chain_metadata),
                    ("tree_nodes", fetched.tree_nodes == block.tree_nodes),
                    ("frontiers", fetched.frontiers == block.frontiers),
                    ("vtx count", fetched.vtx.len() == block.vtx.len()),
                ]
                .into_iter()
                .filter(|(_, same)| !same)
                .map(|(field, _)| field.to_owned())
                .chain(
                    fetched
                        .vtx
                        .iter()
                        .zip(&block.vtx)
                        .filter(|(got, streamed)| got != streamed)
                        .map(|(got, _)| format!("tx {}", display(&got.txid))),
                )
                .collect();
                sync_ensure!(
                    at = next as u32,
                    fetched == block,
                    "StreamTip {next} != GetBlock {next}: differing {differing:?}"
                );
                next += 1;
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
                // stream (unary reply for a pool address > tonic's 4 MiB decode limit)
                let utxos =
                    match zingod.get_address_utxos_stream(vec![address.clone()], from, 0).await {
                        Ok(utxos) => utxos,
                        Err(e) => sync_fail!("zingod GetAddressUtxosStream({address}): {e}"),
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
        let (v2_floor, _) = v2_gauges(zingod).await?;
        let Some(v2_floor) = v2_floor else {
            sync_fail!("{V2_INDEX} never published a durable extent");
        };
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
        let heights = report[V2_INDEX]["heights"].as_u64();
        sync_ensure!(
            at = v2_floor,
            heights.is_some_and(|heights| heights > u64::from(v2_floor)),
            "verify saw {V2_INDEX} commit {heights:?} heights, durable reached {v2_floor}"
        );
        Ok(())
    });

    run.run().await
}

/// compact-block-v2's `(durable extent, serving)` off zingod's exporter (`None` = unpublished)
///
/// - ztest's `ZingodIndex` names no v2 index, its labelled-gauge reads are crate-private
async fn v2_gauges(zingod: &ZingodIndexer) -> anyhow::Result<(Option<u32>, Option<bool>)> {
    let endpoint = <ZingodIndexer as Exporter>::endpoint(zingod).await;
    let endpoint = endpoint.context("zingod metrics endpoint")?;
    let url = format!("{}/metrics", endpoint.url("http"));
    let response = reqwest::Client::new().get(&url).timeout(SCRAPE_TIMEOUT).send().await;
    let response = response.and_then(reqwest::Response::error_for_status);
    let text = response.with_context(|| format!("scrape {url}"))?.text().await;
    let text = text.with_context(|| format!("scrape {url}: body"))?;
    let label = format!("index=\"{V2_INDEX}\"");
    let gauge = |family: &str| {
        text.lines().find_map(|line| {
            let (series, value) = line.split_once('}')?;
            let labels = series.strip_prefix(family)?.strip_prefix('{')?;
            labels.split(',').any(|pair| pair == label).then_some(())?;
            value.split_whitespace().next()?.parse::<f64>().ok()
        })
    };
    let height = gauge("zingod_index_finalized_height").filter(|v| v.is_finite() && *v >= 0.0);
    let synced = gauge("zingod_index_synced").map(|value| value == 1.0);
    Ok((height.map(|value| value as u32), synced))
}

/// zingod's gRPC port as a channel (v2 = `/zcash.lightclient.v2.IndexService/` on it)
async fn v2_channel(zingod: &ZingodIndexer) -> anyhow::Result<tonic::transport::Channel> {
    let endpoint = <ZingodIndexer as IndexerBackend>::endpoint(zingod, "grpc").await?;
    let endpoint = tonic::transport::Endpoint::from_shared(endpoint.url("http"))?;
    Ok(endpoint.connect().await?)
}

fn unhex(hex: &str) -> anyhow::Result<Vec<u8>> {
    anyhow::ensure!(hex.len().is_multiple_of(2), "odd hex length");
    (0..hex.len()).step_by(2).map(|at| Ok(u8::from_str_radix(&hex[at..at + 2], 16)?)).collect()
}
