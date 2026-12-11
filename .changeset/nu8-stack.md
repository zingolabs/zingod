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
- ZIP 273 post-quantum transparent inputs and outputs are indexed: the UTXO set and fees count
  them, and the transparent-address index keeps what each post-quantum lock received in a new
  `pq_receives` map. No RPC serves them yet: compact blocks carry the legacy `vin` and `vout`
  only, and the address methods take legacy addresses only, until the light-client protocol
  defines the fields (zcash/lightwallet-protocol#39)
- **resync the transparent-address index** (delete its directory): its format is now 2, and a
  format 1 directory is refused at start. No other index changes on disk
- refused by name, not indexed: a block or mempool transaction with a value pool delta outside
  ZIP 248's registry. Such a block does not decode, so nothing past it is indexed, and
  `GetMempoolTx` answers `INTERNAL` while a trusted validator's mempool holds such a
  transaction; `SendTransaction` still relays one
- zingod-persistence: a manifest slot is 32 KiB per map table, 64 KiB at least, so an index of
  three maps fits at the default fanout; one- and two-map indexes keep their files
- dependencies: librustzcash NU8 pre-releases (`zcash_primitives` 0.32, `zcash_protocol` 0.12,
  `zcash_transparent` 0.13) from the lazy-decompression fork, `orchard` 0.17 and
  `sapling-crypto` 0.10 pre-releases and `incrementalmerkletree` 0.9.2 from crates.io,
  zebra-network 20 / zebra-chain 19 from the zebra fork (8.0.0-rc.1)
- zingod-peers: a peer answering a transaction request with a different transaction no longer
  ends the request at once; it stays unanswered until the request timeout (zebra-network 18)
