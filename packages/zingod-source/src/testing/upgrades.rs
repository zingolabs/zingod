//! Regtest schedules for a [`MockChain`](super::MockChain) (zebrad regtest's config)

use zcash_protocol::consensus::{BlockHeight, NetworkUpgrade, Parameters};
use zcash_protocol::local_consensus::LocalNetwork;

/// `schedule` with `upgrade` moved to `at` (`None` = never), every other upgrade kept
pub fn rescheduled(
    schedule: LocalNetwork,
    upgrade: NetworkUpgrade,
    at: Option<BlockHeight>,
) -> LocalNetwork {
    LocalNetwork::from_activation_heights(|listed| {
        if listed == upgrade {
            return at;
        }
        schedule.activation_height(listed)
    })
}

/// Overwinter ..= NU6.3 at `height`, NU7 + NU8 off
pub fn all_at(height: BlockHeight) -> LocalNetwork {
    LocalNetwork::from_activation_heights(|upgrade| {
        (!matches!(upgrade, NetworkUpgrade::Nu7 | NetworkUpgrade::Nu8)).then_some(height)
    })
}
