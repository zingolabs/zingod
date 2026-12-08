---
default: minor
---

# zingod, zingod-grpc: light client protocol v2 verification (feature `verification`)

- Off by default at build time (cargo feature `verification`, which brings `lcp-v2`) and at run
  time (`[index.verification_v2] enabled = true`; needs `compact_block_v2` and `tree_state`).
  Without the feature nothing of it is compiled: no index, no digest hashing while decoding
  blocks, no commitment checks
- With the index on, `GetBlockAuth`, `GetBlockRangeAuth`, `GetFilterHeaders` and
  `GetHistoryProof` are served and `GetServerInfo.capabilities` lists `CAPABILITY_VERIFICATION`.
  With it off they answer `UNIMPLEMENTED`
- Per block the index holds the header as mined, each transaction's ZIP 244 / ZIP 229 digest
  tree nodes (its txid for version 4 and earlier), the transparent filter header, the ZIP 244
  `hashAuthDataRoot`, and the ZIP 221 history tree nodes the block completes
- `GetHistoryProof` proves leaves named by height (`leaf_heights`) and by cumulative work
  (`work_points`), sharing the siblings on their paths
- Each block's header commitment is recomputed from the index before the block is written
  (`hashFinalSaplingRoot`, then `hashChainHistoryRoot`, then `hashBlockCommitments`); a mismatch
  stops the index, naming the height
- Enabling the index on an existing deployment builds it from genesis; the other indexes are
  not rebuilt
