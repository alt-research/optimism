//! Optional verifier activation for single-chain and super-root proof execution.
use crate::RollupConfig;
use alloc::collections::BTreeMap;
use alloy_primitives::U256;

/// Chain-specific activation times taken from the proof's trusted rollup configuration.
#[derive(Debug, Clone, Default)]
pub struct AltPqSchedule(BTreeMap<u64, u64>);

impl AltPqSchedule {
    /// Collects only rollups that explicitly opt in.
    pub fn from_configs<'a>(configs: impl IntoIterator<Item = &'a RollupConfig>) -> Self {
        Self(
            configs
                .into_iter()
                .filter_map(|cfg| cfg.hardforks.alt_pq_time.map(|t| (cfg.l2_chain_id.id(), t)))
                .collect(),
        )
    }

    /// Returns whether the verifier is active for this block and chain.
    pub fn is_active(&self, chain_id: u64, timestamp: U256) -> bool {
        self.0.get(&chain_id).is_some_and(|time| timestamp >= U256::from(*time))
    }
}
