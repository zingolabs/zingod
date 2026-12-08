---
default: minor
---

# zingod, zingod-grpc: light client protocol v2 (feature `lcp-v2`)

- Off by default at build time (cargo feature `lcp-v2`) and at run time
  (`[index.compact_block_v2] enabled = true`, path defaulting beside the other indexes). With
  the feature off, nothing changes
- Index `compact_block_v2`: one framed `zcash.lightclient.v2.CompactBlock` per height (shielded
  transactions only, completed tree nodes from level 8, a tree frontier every 1024 blocks, and a
  BIP 158 `transparent_filter` over output scripts and spent outpoints, P = 28, M = 401884653).
  Needs `tree_state` (refused at startup without it) and brings `utxo_set` with it, as
  `compact_block` does
- With the feature compiled in, `tree_state` keeps every node of levels 8–31 (store `FORMAT` 2):
  an existing `tree_state` directory must be rebuilt
- gRPC `zcash.lightclient.v2.IndexService` on the same port. Every error is a status code with
  no message. Metric label `method="v2.<name>"`. Blocks are named by height on the served chain;
  a height past the top is `OUT_OF_RANGE`
- `GetServerInfo`: genesis and tip, the upgrade schedule, `CAPABILITY_LIGHT_CLIENT`, and in
  `transports` `[serve] public_grpc_url` when set
- `GetCompactBlockRange`: the stored records as they are, either direction
- `GetBlock`: the full `Block` (every transaction, full output ciphertexts, `vin`/`vout`) built
  from a trusted validator's (else a peer's) consensus bytes over the stored record, checked
  against its hash and merkle root
- `StreamTip`: blocks after `from` (height and hash; off the best chain = `NOT_FOUND`), the
  mempool, then rollbacks, new blocks, mempool arrivals and departures, as a subscription; `tip`
  after 30 s without an event. Every stream reads one shared log: a block is fetched from a
  validator and encoded once, whatever the number of streams
- `[serve] tip_stream_depth_secs` (default 14400 = 4 h, at least 7500): how far below the tip a
  `from` may be; further back = `OUT_OF_RANGE`. The log holds that stretch's blocks in memory
- `GetStandardFee`: `marginal_fee_zat`, ZIP 317's marginal fee for the block after the verified
  best
- `SendTransaction`: v1's submission path, the verdict as a `SendResult` and, when rejected, a
  `RejectReason`: `EXPIRED` judged by Zingod, `FEE_TOO_LOW` computed by Zingod for a refused
  transaction paying less than ZIP 317's conventional fee, `DOUBLE_SPEND` read from the
  validator's reason
- `GetSubtreeRoots`: each pool's level-16 roots with their completing block
- The verification methods answer `UNIMPLEMENTED` unless built and enabled (feature
  `verification`)
