---
default: minor
---

# zingod: NU8 pre-release stack; v7 transactions (ZIP 248) indexed

- NU8 (ZIP 280, branch id `42e13092`) is read from a validator's schedule like any upgrade:
  `GetLightdInfo` names it and serves its branch id, and a v5+ transaction signed for it is
  admitted from its activation
- v7 transactions decode into every index: transparent inputs and outputs, Sapling, Orchard
  and Ironwood from their effect bundles, each pool's value balance from its value pool delta,
  the block height from the coinbase bundle
- a v7 fee counts the ZIP 233 amount (value removed from circulation), so compact blocks and
  the mempool report the fee the transaction states
- refused by name, not indexed: a block or mempool transaction carrying ZIP 273 post-quantum
  transparent inputs or outputs (`DecodeError::PostQuantumTransparent`), or a value pool delta
  outside ZIP 248's registry. Such a block does not decode, so nothing past it is indexed, and
  `GetMempoolTx` answers `INTERNAL` while a trusted validator's mempool holds such a
  transaction; `SendTransaction` still relays one
- dependencies: librustzcash NU8 pre-releases (`zcash_primitives` 0.32, `zcash_protocol` 0.12,
  `zcash_transparent` 0.13) from the lazy-decompression fork, `orchard` 0.17 and
  `sapling-crypto` 0.10 pre-releases and `incrementalmerkletree` 0.9.2 from crates.io,
  zebra-network 18 / zebra-chain 17 from the zebra fork
- zingod-peers: a peer answering a transaction request with a different transaction no longer
  ends the request at once; it stays unanswered until the request timeout (zebra-network 18)
