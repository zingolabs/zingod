# zingod-consensus

The commitment math a Zcash header's `hashBlockCommitments` field is built from, as consensus
defines it. One implementation, used by both sides of every check: `zingod-source` (a decoded
block's `hashAuthDataRoot`, and `testing::MockChain`, which fills each header's field) and
`zingod-index-verification-v2` (which derives the field again and stores the history nodes).

- `history`: ZIP 221. `Epoch` is the upgrade whose history tree a block is a leaf of (none below
  Heartwood) and builds that block's leaf; `Node` is one tree node in its epoch's format (V1 for
  Heartwood and Canopy, V2 from NU5, V3 from NU6.3), combined, hashed and encoded by
  `zcash_history`; `root` is a tree's `hashChainHistoryRoot` from its peaks.
- `commitments`: ZIP 244. `auth_data_root` is `hashAuthDataRoot` over a block's auth digests
  (`LEGACY_AUTH_DIGEST` for a version 4 or earlier transaction); `block_commitments` is
  `hashBlockCommitments`.

No I/O, no storage layout, no wire type: it depends on `zingod-primitives`, `zcash_history`,
`zcash_protocol`, `blake2b_simd` and `primitive-types` only.
