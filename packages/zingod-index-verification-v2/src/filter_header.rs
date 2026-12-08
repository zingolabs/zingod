//! Draft ZIP "Verification (opt-in)": the chain of transparent filter headers

use blake2b_simd::Params;

/// `header_h` = BLAKE2b-256("ZcashLCFilterHdr", BLAKE2b-256("ZcashLCFilterHsh", `filter`) ‖
/// `previous`) (`previous` at height 0 = all zeros)
pub fn filter_header(filter: &[u8], previous: &[u8; 32]) -> [u8; 32] {
    let hash = |personal: &[u8; 16], parts: [&[u8]; 2]| -> [u8; 32] {
        let mut state = Params::new().hash_length(32).personal(personal).to_state();
        parts.iter().for_each(|part| _ = state.update(part));
        state.finalize().as_bytes().try_into().expect("hash_length(32)")
    };
    let filter = hash(b"ZcashLCFilterHsh", [filter, &[]]);
    hash(b"ZcashLCFilterHdr", [&filter, previous])
}
