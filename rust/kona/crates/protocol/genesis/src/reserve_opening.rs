//! Governance-approved one-time fixed-supply L2 reserve opening for OpenLedger Sepolia 33979006.

use alloc::string::String;
use alloy_primitives::{Address, B256};

/// One-time reserve-opening configuration scoped exclusively to OpenLedger Sepolia 33979006.
#[derive(Clone, Debug, Eq, PartialEq)]
#[cfg_attr(feature = "arbitrary", derive(arbitrary::Arbitrary))]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "camelCase"))]
pub struct ReserveOpening {
    /// Settlement L1 chain ID (11155111).
    pub l1: u64,
    /// Rollup L2 chain ID (33979006).
    pub l2: u64,
    /// Original L2 genesis block hash.
    pub genesis: B256,
    /// Scheduled activation timestamp (must satisfy parent.timestamp < activation_time <= next_time).
    pub activation_time: u64,
    /// Reserve predeploy address (`0x4200000000000000000000000000000000000029`).
    pub reserve: Address,
    /// Exact fixed-supply delta in wei (`"999902000000000000000000"`).
    pub amount: String,
    /// Canonical L1 block hash containing the Safe 1.3.0 approval execution.
    pub approval: B256,
    /// Canonical L1 block number containing the Safe 1.3.0 approval execution.
    pub approval_number: u64,
    /// Approved Upgrade Safe 1.3.0 address.
    pub safe: Address,
    /// Deployed `ReserveActivationRecorder` address on L1.
    pub recorder: Address,
    /// Expected Safe 1.3.0 transaction hash (`safeTxHash`).
    pub safe_hash: B256,
}
