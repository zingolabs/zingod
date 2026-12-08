//! ZIP 244 block commitments: `hashAuthDataRoot`, `hashBlockCommitments`

use blake2b_simd::Params;

/// ZIP 244's digest of a version 4 or earlier transaction's authorizing data
pub const LEGACY_AUTH_DIGEST: [u8; 32] = [0xff; 32];

fn blake2b_256(personal: &[u8; 16], parts: &[&[u8; 32]]) -> [u8; 32] {
    let mut state = Params::new().hash_length(32).personal(personal).to_state();
    for part in parts {
        state.update(*part);
    }
    state.finalize().as_bytes().try_into().expect("hash_length(32)")
}

/// `hashAuthDataRoot` over a block's auth digests, block order (leaves padded with zero digests
/// to a power of two)
pub fn auth_data_root(mut level: Vec<[u8; 32]>) -> [u8; 32] {
    level.resize(level.len().next_power_of_two(), [0; 32]);
    while level.len() > 1 {
        let parent = |pair: &[[u8; 32]]| blake2b_256(b"ZcashAuthDatHash", &[&pair[0], &pair[1]]);
        level = level.chunks_exact(2).map(parent).collect();
    }
    level[0]
}

/// `hashBlockCommitments` (from NU5): `history_root` ‖ `auth_data_root` ‖ 32 zero bytes, hashed
pub fn block_commitments(history_root: &[u8; 32], auth_data_root: &[u8; 32]) -> [u8; 32] {
    blake2b_256(b"ZcashBlockCommit", &[history_root, auth_data_root, &[0; 32]])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Expected = Python `hashlib.blake2b(digest_size=32, person=...)` over the same bytes
    #[test]
    fn auth_data_root_pads_to_a_power_of_two_and_block_commitments_ends_in_zeros() {
        let hex = |bytes: [u8; 32]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let (a, b) = ([1; 32], [2; 32]);

        assert_eq!(auth_data_root(vec![]), [0; 32], "no digest = the zero leaf");
        assert_eq!(auth_data_root(vec![a]), a, "one digest = the root");
        assert_eq!(
            hex(auth_data_root(vec![a, b])),
            "754f093fbd3f95959470193b4ecb0c1c4a836b644d8a3fe0506ef92bbee2d490",
            "H(a ‖ b)"
        );
        assert_eq!(
            hex(auth_data_root(vec![a, b, LEGACY_AUTH_DIGEST])),
            "f63a11c1f5a4eb24413e5aa25de0d5c31effad90b8725eba6a70758ade664cc7",
            "H(H(a ‖ b) ‖ H(legacy ‖ zeros))"
        );
        assert_eq!(
            hex(block_commitments(&a, &b)),
            "37128e95eeb79060384ed423084b4db5b4ee25b2856bf6b14d52b9634b3d27de",
            "H(a ‖ b ‖ zeros)"
        );
    }
}
