# zingod-index-verification-v2

The light client protocol v2 verification index (draft ZIP "Verification (opt-in)"): what
`GetBlockAuth`, `GetBlockRangeAuth`, `GetFilterHeaders` and `GetHistoryProof` answer from.

Built only with the `verification` feature (the crate is empty without it). zingod enables
the index with `index.verification_v2.enabled = true` (off by default; needs `compact_block_v2`
and `tree_state`). With it off, the four methods answer `UNIMPLEMENTED`.

## On disk

Four sequences in one store (`IndexKind::VerificationV2`, `FORMAT` 1), record `h` = height `h`:

| Table | Record |
|---|---|
| `auth` | gRPC-framed v2 `BlockAuth`: the header as mined, one `TxAuthData` per transaction |
| `filter_headers` | 32 bytes: `header_h` of the transparent filter chain |
| `auth_data_roots` | 32 bytes: the block's ZIP 244 `hashAuthDataRoot` |
| `history` | every ZIP 221 history tree node the block completes (empty below Heartwood) |

## What one fold writes

`fold(parent, schedule, &Block, &BlockTreeNodes, out)`:

- `auth`: from `Block::auth()`, which `zingod-source::decode_block` attaches. A version 5 or 6
  transaction gets its ZIP 244 / ZIP 229 digest tree nodes; an earlier one gets its txid. Decode
  recombines every node set into the txid before the block leaves it, so a record never holds
  nodes that do not reproduce the txid.
- `filter_headers`: `BLAKE2b-256("ZcashLCFilterHdr", BLAKE2b-256("ZcashLCFilterHsh", filter) ||
  previous)`, with `previous` all zeros at height 0. The filter is
  `zingod-index-compact-block-v2::transparent_filter`.
- `history`: the block's leaf (tree roots from tree-state's `BlockTreeNodes.roots`), then each
  parent it completes. One tree per upgrade from Heartwood; leaves, node formats and the node
  math are [`zingod-consensus`](../zingod-consensus/usage.md)'s `history`.

Before writing, the fold derives the header's commitment field from what it holds and compares
it with the header: `hashFinalSaplingRoot` from Sapling, ZIP 221's root from Heartwood, ZIP 244's
`hashBlockCommitments` from NU5 (`zingod-consensus`'s `history::root` and
`commitments::block_commitments`). A mismatch is a `FoldError` (the writer panics naming the
height): the index never holds a block whose proofs would not verify.

## Serving

`VerificationReader<V>`: `block_auth(h)`, `auth_range(first, last)` (windows of framed records,
either direction), `filter_headers(low, high)`,
`history_proof(schedule, tip, leaves, work_points)`.

A history proof is for the tree the block at `tip` commits to: the blocks of the upgrade that
block `tip - 1` belongs to, through `tip - 1`. It carries the tip header, the tip's
`hashAuthDataRoot` from NU5, the tree's peaks (leftmost first), and per leaf its header, its
node and its own `hashAuthDataRoot` from NU5. The leaves are `leaves` in request order, then the
leaf whose work range holds each of `work_points` (an offset into the tree's total work, in
`nSubTreeTotalWork`'s encoding; at or past the total = `ProofError::PastTotalWork`).
`HistoryProof.nodes` holds every sibling on those leaves' paths to their peaks once, by level
then leaf index. Nodes are in zcash_history's encoding. The root is the peaks combined leftmost
first.
