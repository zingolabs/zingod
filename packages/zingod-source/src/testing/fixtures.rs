//! Captured blocks (`tests/fixtures/block_<height>.hex`): bytes `MockChain` cannot mint
//!
//! - mainnet, one per transaction era up to NU5
//! - `V7_TESTNET` = testnet, NU8: a shielded-only v7 coinbase + two v7 post-quantum spends

/// v7 only: Ironwood coinbase (no transparent output), 2 txs each spending 1 post-quantum output
/// into legacy + post-quantum outputs
pub const V7_TESTNET: u32 = 4_732_458;

/// Every captured height
pub const HEIGHTS: [u32; 6] = [419_200, 1_000_000, 1_687_104, 2_000_000, 2_500_000, V7_TESTNET];

/// Consensus bytes of the block at `height`
pub fn block(height: u32) -> Vec<u8> {
    let path = format!("{}/tests/fixtures/block_{height}.hex", env!("CARGO_MANIFEST_DIR"));
    let hex = std::fs::read_to_string(&path).expect("fixture readable");
    const_hex::decode(hex.trim()).expect("fixture is hex")
}
