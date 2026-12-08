# zingod-grpc

The wallet-facing `CompactTxStreamer` endpoint: one `GrpcService`, every method dispatched by
path over `RouteDeps`. The wallet-facing contract (each method's answers, status codes):
[the book's wallet chapter](../../book/src/wallets/methods.md).

## What answers each method

Derived answers come from a Zingod index, never the validator; consensus objects a validator
already stores are asked of it ([architecture §1](../../book/src/contributors/architecture.md#1-who-owns-what)).

| Method                                                  | Answered by                                                                                                                                    |
| ------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| `GetLatestBlock`                                        | the served tip (no index read)                                                                                                                 |
| `GetBlock`, `GetBlockRange`                             | compact-block index                                                                                                                            |
| `GetTreeState`, `GetLatestTreeState`, `GetSubtreeRoots` | tree-state index                                                                                                                               |
| `GetAddressUtxos`, `GetAddressUtxosStream`              | transparent-address index                                                                                                                      |
| `GetTaddressBalance`, `GetTaddressBalanceStream`        | transparent-address index                                                                                                                      |
| `GetTaddressTransactions`                               | transparent-address index for the `{height, txid}` set, the bytes as `GetTransaction`'s                                                        |
| `GetTransaction`                                        | validator; none answering: the served mempool's bytes, else the block the txid-location index names, from p2p peers, checked and the transaction cut out |
| `GetStandardFee`                                        | computed (no validator call): `zingod_primitives::protocol::standard_fee` for the block after the verified best: ZIP 317's `marginal_fee`, 5,000 below `FEE_REDUCTION_HEIGHT` (mainnet 3,590,000, testnet 4,465,026) and 1,000 from it; regtest 1,000 at every height. Estimator version 0 |
| `SendTransaction`                                       | chain view [submission](../../book/src/contributors/architecture.md#6-submission): a trusted `checkadmission` answers, then relayed through the peers           |
| `GetMempoolTx`, `GetMempoolStream`                      | chain view [mempool](../../book/src/contributors/architecture.md#5-the-mempool-view): listed by a trusted validator, admitted by a peer quorum, or our own accepted send |
| `GetLightdInfo`                                         | the served `GrpcSnapshot`: its tip, the verified best, the upgrade schedule (no validator call)                                                |
| `GetBlockRangeNullifiers` *(deprecated, TODO: REMOVE)*  | compact-block index, re-projected to nullifiers                                                                                                |
| `GetTaddressTxids` *(deprecated, TODO: REMOVE)*         | as `GetTaddressTransactions`                                                                                                                   |

- "The validator" = the traffic balancer over every `[[trusted_validators]]` entry. An absent
  answer is asked of the next validator (a lagging one may lack a just-mined transaction):
  `NOT_FOUND` only when every one asked said absent.
- Every index can be disabled (at least one stays on); utxo-set, which fills every
  `CompactTx.fee`, runs with compact-block. A disabled index's methods are `UNIMPLEMENTED`; for
  block-hash that is only the by-hash form of `GetBlock` and `GetTreeState`.
- `lightwalletProtocolVersion` = the vendored protos' release (`zingod_proto::LIGHTWALLET_PROTOCOL_VERSION`).
- `SendTransaction` rejections: zebrad's `-1` answers that judge the transaction count as
  rejections; its other `-1`s (queue full, mempool disabled) do not.
- Why the deprecated rows exist:
  [client-requirements.md](../../book/src/contributors/client-requirements.md#two-deprecated-methods-served-until-pepper-sync-moves-off-them).

### Light client protocol v2 (feature `lcp-v2`)

Off by default. With it on, the same `Dispatch` also serves `/zcash.lightclient.v2.IndexService/`.
Each method is a `Method::V2*` variant, and its metric label is `v2.<method>`, so v1 and v2
never share a label. A v1 path never reaches a v2 method, and a v2 path never reaches a v1 one.
Every v2 status is a code alone, with no message (draft ZIP "Errors").

| v2 method | Answered from |
|---|---|
| `GetServerInfo` | compact-block-v2: genesis and tip hashes off its records; the upgrade schedule; `transports` = `with_public_url`'s gRPC URL and the QUIC endpoint's `public_address` + endpoint id, each only when set |
| `GetCompactBlockRange` | compact-block-v2's stored records, each wrapped as `GetCompactBlockRangeResponse.block` by a prefix (no decode). Blocks are named by height alone (`start_height`, `end_height`); ranges run either direction; `start_height` past the top = `OUT_OF_RANGE`, `end_height` past it = the blocks to the top, then `OUT_OF_RANGE` |
| `GetBlock` | A trusted validator's (else a peer's) consensus bytes of the block held at the height, decoded and checked (hash, merkle root; a mismatch reports the member, `UNAVAILABLE`), as a full `Block` over the stored record (`encode_block`). The request names a height; past the top = `OUT_OF_RANGE` |
| `StreamTip` | A subscription (no work slot, like `GetMempoolStream`), served from one log shared by every stream (`tip_log.rs`): each event is framed once and a stream is a cursor into it. A feeder task, started by the first `StreamTip`, follows each publish (`GrpcSnapshots::published`): a `rollback` to the last held block still served, each new served `block` (one validator fetch and one encode, whatever the number of streams), `mempool_add` per servable transaction not yet announced (never one in a held block) and, only while served = best, `mempool_remove` per announced one gone; after 30 s with no event, `tip` (the top held block). The log holds the served blocks of the last `RouteDeps.tip_stream_depth` (time at the target block spacing; zingod's `[serve] tip_stream_depth_secs`, 4 h by default, at least 100 blocks). `from` is the one request that names a block by hash: it must carry a 32-byte hash (`INVALID_ARGUMENT` otherwise), be within the log (above the top or below its reach = `OUT_OF_RANGE`), and be the served block at its height (`NOT_FOUND`: off the best chain). A stream opens with the served blocks after `from` (the current chain, no rollback replayed), then the mempool as announced, then the log as it grows; the first stream waits for the log's first fill. A stream that falls out of reach, or is open across a reorg past it, ends `OUT_OF_RANGE`; a validator outage delays blocks without ending streams |
| `GetStandardFee` | `marginal_fee_zat` = ZIP 317's marginal fee (per logical action) for the block after the verified best, `estimator_version` 0. v1 answers the same rule at the same height |
| `SendTransaction` | v1's path (validate, then broadcast through the chain view). The verdict's `RejectionCause` (`zingod-source`) gives the answer: `ACCEPTED`; `ALREADY_KNOWN` (held or mined); otherwise `REJECTED` with `reject_reason` (left at its default, which a client ignores, for the other two results). `EXPIRED` is judged here against the verified best before any validator is asked. A refusal by a trusted validator's `checkadmission` (or, without it, its `sendrawtransaction`) is then named in this order: `ALREADY_KNOWN`, `EXPIRED` and `DOUBLE_SPEND` are read off the validator's code and reason text (zebrad and zcashd send no typed cause; a reworded reason falls through to the next step); `FEE_TOO_LOW` is computed here for any refusal left, never read off text: the transaction's fee (its prevouts' values from the served UTXO set or a held mempool transaction, minus its outputs, plus the pools' value balances) is below ZIP 317's conventional fee for the block after the verified best (`marginal_fee` x max(2, logical actions)). A transaction whose fee cannot be computed here (a prevout unknown or spent, utxo-set off) is not called `FEE_TOO_LOW`. Zingod never refuses a transaction for its fee itself: one a validator accepts is `ACCEPTED`. Anything else, unparseable bytes included, is `INVALID`. Unreachable = `UNAVAILABLE` |
| `GetSubtreeRoots` | tree-state's level-16 roots completed at or below the v2 top, framed once per NFS publish per pool (`index`, `root`, completing block hash in internal order and height); `start_index` / `max_entries` take one slice. No pool set = Sapling (the enum's zero); a value outside the three = `INVALID_ARGUMENT` |
| `GetBlockAuth`, `GetBlockRangeAuth` | verification-v2's stored `BlockAuth` records, each wrapped as its response's `block_auth` by a prefix (no decode). Heights and codes as `GetBlock` / `GetCompactBlockRange`, against the verification index's own top |
| `GetFilterHeaders` | verification-v2's stored `header_h`, from `start_height` to `end_height`, both included, descending when `start_height` is the greater. `start_height` past the top = `OUT_OF_RANGE`; `end_height` past it = the headers to the top, then `OUT_OF_RANGE` |
| `GetHistoryProof` | verification-v2's stored ZIP 221 nodes: the tree the block at `tip_height` commits to (the blocks of block `tip_height - 1`'s upgrade, through it), its peaks leftmost first, then per leaf (each of `leaf_heights`, then the leaf whose work range holds each of `work_points`, a 32-byte little-endian `nSubTreeTotalWork` offset) its header, node and, from NU5, its `auth_data_root`; `nodes` carries every sibling on those leaves' paths once, by level then left to right, all in zcash_history's node encoding. `auth_data_root` and a 32-zero-byte `block_commitments_terminator` from NU5. A tip or leaf past the top = `OUT_OF_RANGE`; a tip committing to no tree, a served leaf outside the tree, a work point that is not 32 bytes or at or past the tree's total work = `INVALID_ARGUMENT`; more than 1024 leaves and work points together = `RESOURCE_EXHAUSTED` |

The four verification methods need the `verification` feature (off by default; it brings
`lcp-v2`) and are served exactly when `RouteDeps.indexes` holds `IndexKind::VerificationV2`. The
same switch puts `CAPABILITY_VERIFICATION` in `GetServerInfo.capabilities`; without the feature
or without the index each of the four answers `UNIMPLEMENTED`. `CAPABILITY_LIGHT_CLIENT` is
always listed.

#### Over QUIC (feature `quic`)

`GrpcService::with_quic` binds an iroh endpoint (`transport/quic.rs`) beside the TCP listener:
raw-public-key TLS 1.3 with the `QuicKey` (ed25519, `<state_dir>/quic/secret_key`), ALPN
`h3` on every network, relays and address lookup off, aws-lc-rs. The ALPN is readable in the
QUIC Initial packet, so it names nothing Zcash-specific: a client tells the network apart by
`GetServerInfoResponse.genesis_hash`, and a client of another network completes the handshake.
One bidirectional stream = one call in the draft ZIP's call framing:

```text
frame:  flag (u8) │ length (u32 BE) │ body
client: 0x00 method path │ 0x00 request │ (0x40 keepalive)* │ (0x20 cancel)?
server: (0x00 response │ 0x40 keepalive)* │ 0x80 status (length 1: the gRPC code) │ FIN
```

A stream carries only frames. The client's first message frame is the method's gRPC path, its
second the request. Up to the request frame the server reads frames by the rules listed below
(`framing::frame`): keepalive and unknown frames are skipped wherever they come, before the path
frame or between it and the request; a cancel frame, a close or a reset ends the stream with
nothing written; a misused frame is answered as after the request. In addition:

- a path frame longer than `PATH_LIMIT` (256 bytes; the longest v2 path is 56), or a path that
  is not UTF-8 or names no v2 method here, is answered `UNIMPLEMENTED` at once. The body of an
  over-long path frame is not read.
- `CALL_OPEN_TIMEOUT` (10 s) bounds the stream's opening to the end of the path frame, and
  again the path frame to the request's frame header. Skipped frames do not extend either. On
  expiry the stream is closed with nothing written.

While a call is open the server writes a keepalive frame (flag `0x40`, length 0) whenever
`KEEPALIVE_INTERVAL` (30 s) passes without it writing a frame, from the request's frame header
on: while the handler is queued or working, and between a stream's responses. A keepalive is
only written between whole frames, and none is written while a response write is blocked on a
client that is not reading.

While a call is open the server also keeps reading the client's side (`framing::client_side`),
five bytes at a time, holding no slot:

- a keepalive frame (flag `0x40`, length 0) counts as heard, as does any other whole frame.
  With no whole client frame for `CLIENT_SILENCE_LIMIT` (90 s; the client's interval is 30 s)
  the call is ended with `RESOURCE_EXHAUSTED`. This timer does not depend on writes failing or
  blocking, so it also ends a call over a transport whose writes always succeed (Nym).
- a cancel frame (flag `0x20`), or the client closing or resetting its stream, cancels the call
  at once; nothing more is written, no status frame included. The cancel flag alone cancels:
  its length is not checked and a body is not read.
- a frame with a flag this version does not know is skipped: its declared body is read and
  dropped, and it counts as heard. One such frame may carry at most 64 KiB
  (`SKIPPED_FRAME_LIMIT`); a longer one ends the call with `RESOURCE_EXHAUSTED`.
- a frame this version defines, misused, ends the call with `INVALID_ARGUMENT`: a third
  message frame (flag `0x00`), a keepalive with a body, or the status flag `0x80` (the
  server's own frame).
- a client that closes its side right after its request therefore cancels its own call: it
  must keep its side open until the status frame.

Each of these drops the handler and its response body, which is what releases the work slot and
the stall ticket and records the stream as `CANCELLED` (the same path as an h2 client that goes
away mid-stream). The reason is logged at debug (`cancelled`, `client_silent`,
`protocol_violation`, `client_frame_too_large`). If the call is ended while a frame is half
written (only possible when the client is not reading), no status frame follows: the stream is
just closed.
A request message cut short by the client's close is answered by the handler,
`INVALID_ARGUMENT`; a close anywhere before the request's body is a cancel.

The framing itself is `transport/framing.rs` (`framing::call`): generic over any `AsyncRead` /
`AsyncWrite` pair. The method is named by its gRPC path (`/zcash.lightclient.v2.IndexService/GetBlock`)
in the call's first message frame, and resolved by the gRPC router's own lookup (`Method::of`); only v2
methods are reachable this way. The second message frame is the request body of an ordinary
`http::Request` for that method, so each call runs the same guard and dispatch as h2 (body cap and deadline, admission
slot, client share, stall ticket, metrics as `protocol="quic"`). Per connection, the same as h2:

- unvalidated source address = QUIC Retry first (per-client caps count addresses that answered)
- total and per-client connection caps, the guard's stall watch, `max_connection_age` / `_idle`
  and the operator hold; retired = no new streams, `max_connection_age_grace` for the rest
- 100 concurrent streams, no unidirectional ones; keepalive 30 s, idle timeout 50 s (h2's ping
  cadence + pong deadline). These act on the connection; the 90 s client-silence limit acts on
  each call. A silent call on a healthy connection is still ended at 90 s, and a call with
  keepalives counts as an open stream, so `max_connection_idle` never fires under it. Connection
  age retirement and the stall watch still apply to it, as to an h2 stream
- a call ends once its bytes are acknowledged (a connection close drops unacknowledged data)

A path that names no v2 method here (an unknown name, a v1 method, another major version's
package, an empty path, bytes that are not UTF-8) = `UNIMPLEMENTED`, answered as soon as the path
is read. The whole path must arrive within 10 s of the stream opening; a stream that closes or
stalls inside it gets nothing. A known method whose request frame is cut short =
`INVALID_ARGUMENT`. Headers (`grpc-timeout`, retry pushback)
have no QUIC form: a call's deadline is the client's.

## RouteDeps

```rust
let routes = RouteDeps {
    grpc_snapshots: publisher.handle(),  // zingod_grpc_snapshot::GrpcSnapshots<V>: one load per request
    chain_view: Arc::clone(&view),       // Arc<ChainView<S>>: SendTransaction
    validators,                          // zingod_traffic::TrafficBalancer<S>: GetTransaction
    network,                             // declared (GetLightdInfo.chainName)
    version: env!("CARGO_PKG_VERSION"),  // the daemon's (GetLightdInfo.version)
    max_address_rows,                    // receives one t-address request may walk
    indexes,                             // Vec<IndexKind>: the configured ones
};
let server = GrpcService::new(grpc_listen_address, limits)  // limits.trusted_proxies included
    .with_retire(retire)                 // the owner's operator hold (zingod_grpc::Retire)
    .with_health(health)
    .with_tls(tls);
let routing = server.routing();
tokio::spawn(server.bind().await?.run(cancel.child_token()));
// … boot …
routing.route(routes);
```

A server binds and runs before its routes exist (an owner still booting or downloading an index
snapshot): it answers health from the start and every method `UNAVAILABLE` (`starting: not routed
yet`) until `route(routes)`. Routing twice panics.

- **One `GrpcSnapshot` per request** (G1): each handler loads one and reads only it for the
  request or the whole stream (`served()?`, `indexed()` for tree states, `mempool()?`,
  `lightd()?`). Exceptions: `SendTransaction` (`chain_view.validate_transaction` →
  `broadcast_transaction`) and `GetTransaction` (`validators.lookup`, then the served mempool's
  bytes, else the peers' block the txid-location index names).
- No height named = the served tip. A height named = up to `IndexesAtBlock::answers_through(kind)`:
  a point read past it is `NOT_FOUND`, a range streams to it, then `OUT_OF_RANGE`.
- By `BlockID.hash`: `height_of(hash)` in the `block_hash` view names the height, and the
  answering index must hold the same hash there (else `NOT_FOUND`). Block-hash disabled = a hash
  request is `UNIMPLEMENTED`.
- An index missing from `RouteDeps::indexes` = disabled: its methods are `UNIMPLEMENTED` naming
  it, served or not. An unknown path is `UNIMPLEMENTED`.
- `zingod_grpc_snapshot::Unavailable` → `UNAVAILABLE` with its message.
- `S` = the validators' `ChainDataSource`; `V` = the indexes' `zingod_persistence::PinnedView`
  (zingod: `DiskView`).
- `limits: GrpcLimits` is zingod's `[grpc]` table as parsed (unknown keys refused).
- `bind().await` takes the socket (a failure = `GrpcServeError::Bind`, so a boot failure). Once
  `cancel` fires, `run`
  closes the listener, sends every connection a GOAWAY, and returns when they have all closed or
  `drain_timeout` has passed. `run` has no failure of its own: accept errors back off and retry.
- `chainName`, the tree state's `network` and the t-address mismatch message spell the network
  as lightwalletd does (`main` / `test` / `regtest`), from `routes::info::chain_name`.

### Adding a method

Every method is one `Method` variant in `service.rs`; its name is its wire name and its `method`
metric label. A new RPC is:

1. a `Method` variant,
2. its arm in `Method::route`: its `Reply` and the index whose view its handler reads (`None` =
   reads none, so never disabled); every method but `GetMempoolStream`
   (`Method::is_subscription`: idle between arrivals) takes a work slot,
3. its arm in `Wired::handle`, which hands the handler its decoded request (`wire::decode`, or
   `wire::decode_each` for a client stream); the handler returns `Result<Response<Body>, Status>`
   built with `wire::unary_response`, `wire::streamed_response` or `wire::streaming`, never by
   hand (`streaming` joins ready records into full DATA frames).

Both matches are exhaustive, so the compiler names the arms a new variant still needs. An `Err`
becomes its status in one place (`Wired::answer`).

### Why `GetTransaction` forwards

Raw transaction bytes are consensus data the validator already stores. Indexing them would be a
second copy of the chain, far larger than the compact store (compact blocks drop proofs,
signatures and 528 of each 580-byte note ciphertext), to serve a read that happens only for
transactions a wallet already trial-decrypted. The address methods are the opposite case: they
are *derived*, so forwarding them would mean a second implementation that can disagree, or a
dependency on a validator index Zebra need not have. The path with no validator answering:
[architecture §1](../../book/src/contributors/architecture.md#1-who-owns-what).

## Serve stack

hyper-util's HTTP/2 server around the path dispatch, not `tonic::transport::Server`, so the
accept loop is zingod's. Outermost first, per connection after the first three:

```text
accept ─ total cap ─ PROXY header (trusted peers) ─ per-client cap ─ TLS ─ h2 / HTTP/1.1
  ─ health (resolves the RPC) ─ CORS + gRPC-web (with_grpc_web) ─ guard (metrics, admission,
    origin gate, stall watch) ─ dispatch (grpc-timeout, request body) ─ handler
```

The guard (`guard.rs`) wraps each response body once: the body owns its admission slot, its
stall-watch ticket and its close-out metrics, so all three end when hyper drops it.

- **Slot** held for the stream's life (bounds work in progress; freed per message, the 2-core
  bench admitted past its CPU: 7× the failed sessions).
- **Client share**: one `stall::Client` (IPv4 address / IPv6 /64) has ≤
  `GrpcLimits::work_share_per_ip` of the limit (`WorkShare::of`, ≥ 1) as live work streams
  (`AdmissionState::clients`, counted until the `Slot` drops, reclaimed or not: no
  reclaim-then-reopen growth; entry gone at 0); refused past it = `Refusal::ClientShare`, never
  the overload's (one client cannot take a node out of rotation).
- **Owing** = handed a frame, not polled since. hyper 1.10 (`PipeToSendStream`) polls a body only
  once its last frame fits the client's window, so owing = waiting on the client (≈ 2 messages
  buffered).
- **Reclaim** (`stall::reclaim_idle`, every 250 ms while `AdmissionState::pressed`): a stream
  owing past `stall::GRACE` (1 s) loses its slot (`Claim::held` swapped, so the sweep and the
  drop never both release). A stream leaves the owing list under the watch's lock before it
  resumes; resuming takes a slot back even past the limit (never refused mid-stream).
- **Parked memory** (`stall::Parked`): each owing ticket charges 4 KiB + 2 × its frame against
  `HostCapacity::parked_bytes`; over it, the client (IPv4 address / IPv6 /64) owing most loses
  its connection owing most (only the connection can go: hyper never polls a stalled body).
- **Body before admission**: the guard collects the request body whole (`wire::collect_request`:
  method cap, 30 s) before `admit`, its bytes charged meanwhile (`stall::Arriving`), so a
  headers-only or trickled request holds no work slot and its buffer stays in the parked budget.
- **Hardware-sized caps** are no config: `HostCapacity` (zingod derives it from the open-file
  limit and memory, `daemon/capacity.rs`), `adaptive::WORK_CEILING`, 100 streams per connection.
  The rest: [the example config](../../book/src/operators/zingod.toml).

- **Health** (`with_health(Arc<dyn Health>)`): `GET /readyz` (`200` / `503`) and `GET /status`
  (always `200`), answered before admission over HTTP/1.1 or h2, so they never take a work slot.
  Each connection may send 10 at once and regains one per second; past that `429`. A non-`GET`
  is `405`, any other path over HTTP/1.x `404` — forwarded to the gRPC-web stack instead when
  `with_grpc_web(true)` (browser gRPC-web and its CORS preflight ride HTTP/1.1).
- **Browser gRPC-web** (`with_grpc_web(true)`): `tower-http` CORS (`*`, grpc-status / grpc-message
  / `grpc-retry-pushback-ms` exposed) answers the preflight, `tonic-web` translates gRPC-web
  framing; native gRPC is untouched (CORS short-circuits only an `OPTIONS` preflight). Off = no
  CORS, so a browser is refused. Per-origin policy is the gate below.
- **Origin gate** (`with_origin_gate(Arc<OriginGate>)`, read in `guard.rs`): a request's `Origin`
  → `block` (`PermissionDenied` before admission), else the normal admission path; `allow` only
  carves a host out of a blocked parent, never lifts a cap (`Origin` is client-settable). A
  missing `Origin` (native clients) is default and uncounted. Markers are set operator-side
  (`zingod origin`) and swapped whole each second; `verdict` folds an incoming host to the
  most-specific marker covering it.
- **TLS** (`with_tls(Tls::load(files)?)` or `with_tls(Tls::self_signed(dir, listen)?)`): rustls
  with the aws-lc-rs provider, ALPN `h2` then `http/1.1` (load-balancer monitors connect over
  HTTPS/1.1). A missing or mismatched pair fails `Tls::load`, never plaintext. The files are
  checked every 60 s; a changed pair serves new connections, one that fails to load is logged
  while the previous pair keeps serving. `Tls::self_signed` writes `dir/cert.pem` + `dir/key.pem`
  on first use (SANs: `localhost`, the loopbacks, `listen`'s address) and then loads them the same
  way, so an operator may replace them in place; `leaf_sha256()` is the served certificate's
  fingerprint for the owner's startup log.
- **Connection age and idleness** (gRPC A9). Wallets hold one connection for hours, so without
  an age limit they never re-resolve DNS. At its age (drawn per connection within ±10%, so
  connections opened together do not cycle together) or once idle, a connection gets a GOAWAY;
  its in-flight streams then have `max_connection_age_grace`.
- **Operator hold** (`Retire`, the owner's, handed in with `with_retire`, so a hold may start
  before the server exists). `Retire::hold(delay)`: once `delay` has passed, every connection
  gets the same GOAWAY + grace, those open then and each one accepted while held. A repeated
  `hold` keeps the first deadline; `resume()` lifts it. `Retire::state()` = `Hold::Off`,
  `Draining` or `Drained`.
- **Adaptive limit** (`adaptive.rs`, Netflix concurrency-limits' Gradient2). The input is CPU
  queueing: every connection and stream task is spawned through one `tokio_metrics::TaskMonitor`
  (`transport.rs`'s `Timed` executor), and each 500 ms window's mean woken → polled delay is a
  sample (≥ 10 wakes, else skipped). A task waiting on a read, a client or the network is not
  ready, so none of those count. Every 10 windows (5 s) a decision takes their upper median (a
  block rush moves ≤ 4); over the 100 ms budget three decisions running (15 s) shrinks the limit
  by `clamp(budget / median, 0.5, 1)`, smoothed at 0.2, never under 128; each decision not over
  grows it 10 % toward `WORK_CEILING` (≈ 2.5 min from the floor). Gradient2 proper times whole
  requests (queueing included); zingod's earlier input, its own production time, stayed ~0 ms
  with the bench's CPU saturated. Each decision sets `adaptive_stream_limit`,
  `adaptive_stream_ceiling` and `adaptive_scheduling_delay_seconds`.
- **Overload report.** `GrpcService::admission()` → `AdmissionState::overloaded()`, the
  [overload](#overload) latch, stepped every 10 s (`overload::TICK`).
- **Trusted proxies.** A peer inside `trusted_proxies` must open with a PROXY header (v1 or v2,
  read under 5 s, ≤ 4 KiB), and the per-client cap counts the address it names; `LOCAL` /
  `UNKNOWN` count the proxy itself.
- Each accepted socket gets `TCP_NODELAY` and, on Linux, `TCP_NOTSENT_LOWAT` = 128 KiB: unsent
  bytes wait in h2, not the kernel, so a unary reply is not stuck behind a range already queued
  on the same connection.
- Request bodies are capped before decode ([sizes](../../book/src/wallets/status-codes.md)).
- **Deadline.** `grpc-timeout` is read at arrival (a malformed value is ignored, as tonic
  ignores it). Past it a pending handler answers `DEADLINE_EXCEEDED` and a stream ends with
  `DEADLINE_EXCEEDED` trailers; its slot goes with it, a queued read is skipped, and a read
  already on a thread finishes there (bounded by `read_threads`).
- **Unread.** A body that handed hyper a frame and is not polled again (flow control stalled on
  a client that stopped reading) owes that frame. Once any stream on a connection has owed for
  `unread_timeout`, the connection is closed. An idle stream (a quiet mempool subscription, a
  pending read) never owes.
- **Frames.** Records ready back to back are joined into DATA chunks of up to 16 KiB, and a
  record of 16 KiB or more passes through uncopied. One small frame per record makes an h2
  0.4.16+ client that reads late answer `GOAWAY too_many_data_frames` (lightwalletd #593).
- `method` and `code` metric labels come from fixed sets, so a misbehaving client cannot grow
  the series count.

### Index reads

Every read that touches index files runs on the read pool (`read_pool.rs`): `read_threads`
threads of its own, oldest read first, never a runtime worker and never tokio's blocking pool.
That pool belongs to sync's index writes and the `/metrics` scrape, so a wallet surge cannot delay
the tip or blind monitoring. Address-history scans (`ReadPool::scan`, the three
`transparent_address` index reads) have `scan_threads` threads apart, so they never queue a block
read. At most `read_threads` reads are in flight: a read whose request was
cancelled before a thread took it is skipped, so cancellations cannot stack reads. A read's wait
for a thread is `read_wait_seconds{pool}` (`read` / `scan`); the adaptive limit never sees it (a slow disk fills held
slots instead, and refusals reach the overload latch). Sizing per device:
[operators: settings](../../book/src/operators/dos-protection.md#settings).

### Answered without a read

The answers every synced wallet asks for right after each block never wait for a read thread:

| Answer | Why it needs no read |
|---|---|
| `GetLatestBlock` | the served tip |
| `GetBlock` by height, in the NFS layer | RAM record |
| `GetBlockRange`, in the layer | one RAM record per chunk, projected on read |
| `GetMempoolStream` opening | framed once per served-tip epoch |
| `GetTreeState` (layer heights), `GetLatestTreeState` | framed once per NFS publish |
| `GetSubtreeRoots` | each pool's list framed once per NFS publish; a request = one slice |

The tree-state memos (`memo::PerView`) are keyed on the NFS publish (the `NfsPublication` `Arc`),
not the `GrpcSnapshot`, which moves on every chain-view fold. A new publish starts empty, so
there is no invalidation rule. The first ask per publish computes on a read thread; concurrent
asks await that one computation without holding a thread (`tokio::sync::OnceCell`), and every
later ask is answered inline.

### Overload

`overload.rs`: each 10 s tick's share of connections hurt, smoothed by an EWMA (60 s time
constant, elapsed-weighted, per cause). Hurt = refused at the adaptive limit (`Wallet` mark: once
a tick) or held back by a congested uplink (the sampler's latest mean waiting connections, a
level, as its dumps and the ticks never align). No minimum count: a refusal needs ≥ 128 in
flight, the network part ≥ 10 senders congested 30 s. Rules:
[operators: overload](../../book/src/operators/dos-protection.md#overload).

### Uplink sampler

`tcp_info.rs`, one task per listener (spawned beside the accept loop, ends with it): every 10 s a
`sock_diag` dump of ESTABLISHED sockets on the listener's port, both families, keyed by socket
cookie (never reused; a 4-tuple is, as NAT ports recycle). A socket first seen counts whole (opened
since the last dump); the first dump only primes; a closed one drops out.

- waiting = `tcpi_busy_time` minus its receive-window and send-buffer parts
- floor = the socket's lifetime lowest `min_rtt` (`Seen`: the kernel's windows over
  `tcp_min_rtt_wlen`, 300 s, and a standing queue lifts it); queue delay = srtt above it
- waiting reaches the overload latch only once `Window::congested` (≥ 10 sending sockets, median
  queue delay or retransmitted share over its line) holds unbroken for 30 s (`Congestion`): a full
  uplink stays congested, slow wallets' own queues flap (bench: ≤ 18 s unbroken)

A trusted proxy's sockets are skipped (their state = the proxy's hop). A refused dump stops the task
with one warning; serving never depends on it. Rules:
[operators: overload](../../book/src/operators/dos-protection.md#overload).

### Serving log

`run` logs one `Serving` summary a minute under the caller's span, from the same close-outs the
metrics count; its fields and levels:
[operators: the `Serving` line](../../book/src/operators/monitoring.md#the-serving-line).

- Latency metrics by each `Method`'s `Reply` (a test holds every method to `service.proto`): a
  unary reply records `duration_seconds` (`OK` answers only), a server stream
  `first_message_seconds`.

## Stored bytes on the wire

Compact-block records are stored gRPC-framed (`[0x00][len:be32][message]`), so `GetBlock` and
`GetBlockRange` write the index's bytes (pool-pruned by its `RangeCursor`) straight into the
response body. Only `GetLatestBlock` and the deprecated `GetBlockRangeNullifiers` re-projection
encode messages. Tree-state, transparent-address and chain-view answers are domain values,
framed by their dispatch. `GetMempoolStream`'s opening is one DATA chunk, framed once per
served-tip epoch and shared by refcount, so the per-block reconnect of every wallet costs one
render; each later arrival is its own record.
