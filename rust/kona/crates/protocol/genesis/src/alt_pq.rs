//! Optional verifier activation for single-chain and super-root proof execution.
use crate::RollupConfig;
use alloc::collections::BTreeMap;
use alloy_op_hardforks::AltVerifiers;
use alloy_primitives::U256;

/// Chain-specific activation times taken from the proof's trusted rollup configuration.
#[derive(Debug, Clone, Default)]
pub struct AltPqSchedule(BTreeMap<u64, AltVerifiers<Option<u64>>>);

impl AltPqSchedule {
    /// Collects only rollups that explicitly opt in.
    pub fn from_configs<'a>(configs: impl IntoIterator<Item = &'a RollupConfig>) -> Self {
        Self(
            configs
                .into_iter()
                .filter_map(|cfg| {
                    let times = AltVerifiers {
                        sphincs: cfg.hardforks.alt_pq_time,
                        xmss: cfg.hardforks.alt_xmss_time,
                        sphincs_v2: cfg.hardforks.alt_sphincs_v2_time,
                    };
                    (times.sphincs.is_some() || times.xmss.is_some() || times.sphincs_v2.is_some())
                        .then_some((cfg.l2_chain_id.id(), times))
                })
                .collect(),
        )
    }

    /// Returns whether leanSPHINCS is active for this block and chain.
    pub fn is_active(&self, chain_id: u64, timestamp: U256) -> bool {
        self.verifiers_at(chain_id, timestamp).sphincs
    }

    /// Selects the activated schemes for the chain under execution.
    pub fn verifiers_at(&self, chain_id: u64, timestamp: U256) -> AltVerifiers<bool> {
        self.0.get(&chain_id).copied().unwrap_or_default().active_at(timestamp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alt_verifiers_follow_each_chain_and_block() {
        let mut a = RollupConfig::default();
        a.l2_chain_id = 901.into();
        a.hardforks.alt_xmss_time = Some(6);
        a.hardforks.alt_pq_time = Some(10);
        let mut b = RollupConfig::default();
        b.l2_chain_id = 902.into();
        b.hardforks.alt_pq_time = Some(0);
        let schedule = AltPqSchedule::from_configs([&a, &b]);
        for (id, time, sphincs, xmss) in [
            (901, 5, false, false),
            (901, 6, false, true),
            (901, 10, true, true),
            (902, 100, true, false),
            (903, 100, false, false),
            (901, 5, false, false),
        ] {
            assert_eq!(
                schedule.verifiers_at(id, U256::from(time)),
                AltVerifiers { sphincs, xmss, sphincs_v2: false }
            );
        }
    }
}
