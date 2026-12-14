//! Mainnet light-wallet index: built from empty to the live tip, then held to zebra
//!
//! - zebra = optimized fork (`elicbarbieri/zebra` `perf/indexer-block-range-v7`: v7.0.0 + lazy point
//!   decompression, stored-bytes `GetBlockRange`), restored at `NU7_MAINNET`, following mainnet
//! - `index`: blocks over zebrad's indexer gRPC (`validator_client = "grpc"`), the rest over
//!   JSON-RPC; at completion each index held to zebra + `zingod verify`
//! - Throughout: every 5 s the durable tip's block + trees vs zebra; durable extents never shrink
//! - Probe bodies = `checks` (shared with the testnet profile)
//!
//! `ztest sync start zingod_index_construction`

mod checks;

use std::num::NonZeroU32;
use std::time::Duration;

use ztest::prelude::*;
use ztest::snapshots::NU7_MAINNET;
use ztest::sync::Severity::Fatal;
use ztest::sync::{hours, mins, secs, Op, OpSet, SyncOutcome, SyncRunner};
use ztest::sync_ensure;
use ztest::zebrad_sync::SyncBudget;

// ── topology ──────────────────────────────────────────────────────────────────────────────────

/// Over tailscale (office IP = no public peers)
/// - zingo-infra `golden-mainnet` via tekau NodePort
/// - `elicb-home-server` zebrad's reserved tailnet listener (public 8233 inbound full)
const TRUSTED_MAINNET_P2P: [&str; 2] =
    ["tekau.vaquita-altair.ts.net:30233", "elicb-home-server-zebra.vaquita-altair.ts.net:8234"];
/// Snapshot restores 277 GiB; zebrad appends past the pin
const CHAIN_DISK_GIB: u64 = 320;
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
/// zebrad's catch-up past the pin: 4 verify threads of its 6 cores (rest = zingod's block reads +
/// RocksDB); verify + download depth = zebra's defaults
const ZEBRA_SYNC_BUDGET: SyncBudget = SyncBudget {
    verify_threads: NonZeroU32::new(4),
    full_verify_blocks: NonZeroU32::new(20).expect("non-zero"),
    download_blocks: NonZeroU32::new(50).expect("non-zero"),
};
/// Above any mainnet address (pool payouts hold millions of receives): the oracle holds whole
/// histories to zebra; the budget's own refusal = unit-tested in zingod-index-transparent-address
const MAX_ADDRESS_ROWS: NonZeroU32 = NonZeroU32::new(1_000_000_000).expect("non-zero");

// ── phase windows ─────────────────────────────────────────────────────────────────────────────

const TICK: Duration = secs(15);
const INDEX_CAP: Duration = hours(48);
const READY_WINDOW: Duration = mins(20);
/// First minutes = zebrad opening a 277 GiB state, not indexing
const STALL_WINDOW: Duration = mins(15);
/// Seeding = DNS + handshake; never latching = a peerless zebrad serving its pin
const PEERING_WINDOW: Duration = mins(10);
/// Peers but still on the pin = handshakes that never turn into block download
const SNAPSHOT_EXIT_WINDOW: Duration = mins(30);
/// zingod trails a moving zebra by one poll batch
const TERMINAL_WINDOW: Duration = mins(30);
/// Zebrad may still be closing the pin → tip gap at completion
const NETWORK_CATCHUP_WINDOW: Duration = hours(3);
/// Sequential read of every committed byte against its page checksums; UNMEASURED
const VERIFY_TIMEOUT: Duration = hours(3);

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
    description = "light-wallet indexes built from empty to the live mainnet tip, then held to zebra",
    subject = indexer,
    timeout = "60h",
    qos = sync,
    footprint = "16c/20Gi",
    tags = ["mainnet", "zingod", "index", "light-wallet", "nu7", "live-tip"],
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
            .sync_budget(ZEBRA_SYNC_BUDGET)
            .indexer()
            .follow_from(NU7_MAINNET, TRUSTED_MAINNET_P2P)
            .disk(Disk::gib(CHAIN_DISK_GIB))
            .resources(Cpu::cores(6), Mem::gib(10)),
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
    let pinned_tip = run.chain().tip_height;

    // ── throughout ────────────────────────────────────────────────────────────────────────────

    let durable = checks::DurableExtents::default();
    run.throughout().always("durable_extents_never_shrink", Fatal).every(secs(30)).check(
        async move |_, (_, zingod)| checks::durable_extents_never_shrink(&durable, zingod).await,
    );
    run.throughout().always("committed_tree_states_are_zebras", Fatal).every(secs(5)).check(
        async |_, (zebra, zingod)| checks::committed_tree_states_are_zebras(zebra, zingod).await,
    );
    run.throughout()
        .always("committed_blocks_are_zebras", Fatal)
        .every(secs(5))
        .check(async |_, (zebra, zingod)| checks::committed_blocks_are_zebras(zebra, zingod).await);
    run.throughout().at_completion("no_restart", Fatal).check(async |s, _| {
        sync_ensure!(s.restarts() == 0, "{} restarts (nothing here kills a pod)", s.restarts());
        Ok(())
    });

    // ── index: liveness ───────────────────────────────────────────────────────────────────────

    let index = run.phase("index", async |(_, zingod)| Ok(zingod.clone()));
    index.tick(TICK).timeout(INDEX_CAP).requires_work(OpSet::of(&FETCHED_OPS));

    index
        .eventually("index_advances", Fatal)
        .window(STALL_WINDOW)
        .check(async |s, _| Ok(s.progressed_within(STALL_WINDOW)));
    index
        .eventually("validator_found_peers", Fatal)
        .window(PEERING_WINDOW)
        .check(async |_, (zebra, _)| Ok(zebra.has_peers().await? == Health::Ok));
    index
        .eventually("validator_left_the_snapshot", Fatal)
        .window(SNAPSHOT_EXIT_WINDOW)
        .check(async move |_, (zebra, _)| Ok(u32::from(zebra.chain_height().await?) > pinned_tip));
    index.sometimes("fetched_past_the_newest_activation").check(async |s, (zebra, _)| {
        checks::fetched_past_the_newest_activation(s.height(), zebra).await
    });

    // ── index: held to zebra at completion ────────────────────────────────────────────────────

    index
        .at_completion("every_index_serves", Fatal)
        .within(TERMINAL_WINDOW)
        .check(async |_, (_, zingod)| checks::every_index_serves(zingod).await);
    index
        .at_completion("validator_at_network_tip", Fatal)
        .within(NETWORK_CATCHUP_WINDOW)
        .check(async |_, (zebra, _)| checks::validator_at_network_tip(zebra).await);
    index.at_completion("served_tip_is_the_validator_tip", Fatal).within(TERMINAL_WINDOW).check(
        async |_, (zebra, zingod)| {
            checks::served_tip_is_the_validator_tip(zebra, zingod, FINALISED_DEPTH).await
        },
    );
    index
        .at_completion("lightd_info_is_zebras", Fatal)
        .check(async |_, (zebra, zingod)| checks::lightd_info_is_zebras(zebra, zingod).await);
    index
        .at_completion("subtree_roots_are_zebras", Fatal)
        .check(async |_, (zebra, zingod)| checks::subtree_roots_are_zebras(zebra, zingod).await);
    index.at_completion("ladder_blocks_and_trees_are_zebras", Fatal).check(
        async |_, (zebra, zingod)| checks::ladder_blocks_and_trees_are_zebras(zebra, zingod).await,
    );
    index.at_completion("block_range_across_the_seam_is_zebras", Fatal).check(
        async |_, (zebra, zingod)| {
            checks::block_range_across_the_seam_is_zebras(zebra, zingod).await
        },
    );
    index
        .at_completion("mempool_stream_is_zebras", Fatal)
        .within(TERMINAL_WINDOW)
        .check(async |_, (zebra, zingod)| checks::mempool_stream_is_zebras(zebra, zingod).await);
    index.at_completion("coinbase_balances_are_zebras", Fatal).check(async |_, (zebra, zingod)| {
        checks::coinbase_balances_are_zebras(zebra, zingod).await
    });
    index.at_completion("index_files_verify_clean", Fatal).check(async |_, (_, zingod)| {
        checks::index_files_verify_clean(zingod, VERIFY_TIMEOUT).await
    });

    run.run().await
}
