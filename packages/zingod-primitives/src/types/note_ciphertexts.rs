//! Output fields a compact output drops: light client protocol v2's full `Block` / `Transaction`

use super::PerPool;

/// One Sapling output's or Orchard-shaped action's (`cv` = Sapling `cv`, Orchard `cv_net`)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoteCiphertexts {
    pub enc_ciphertext: Vec<u8>,
    pub cv: [u8; 32],
    pub out_ciphertext: Vec<u8>,
}

/// One transaction's [`NoteCiphertexts`] per pool, bundle order (= its outputs', actions')
pub type FullCiphertexts = PerPool<Vec<NoteCiphertexts>>;
