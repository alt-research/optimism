use crate::{ChainProvider, PipelineError, PipelineErrorKind};
use alloc::{format, string::ToString};
use alloy_eips::{BlockNumHash, eip2718::Encodable2718};
use alloy_primitives::{B256, Bytes, TxKind, U256, address, b256, keccak256};
use kona_genesis::{ReserveOpening, RollupConfig};
use kona_protocol::L2BlockInfo;
use op_alloy_consensus::{TxDeposit, UpgradeDepositSource};

const SEPOLIA_L1_CHAIN_ID: u64 = 11_155_111;
const SEPOLIA_OPENLEDGER_L2_CHAIN_ID: u64 = 33_979_006;
const SEPOLIA_OPENLEDGER_AMOUNT: u128 = 999_902_000_000_000_000_000_000;
const SEPOLIA_OPENLEDGER_AMOUNT_STR: &str = "999902000000000000000000";
const GAS: u64 = 100_000;
const L1_BLOCK_NUMBER_CALLDATA: [u8; 4] = [0x83, 0x81, 0xf5, 0x8a];

const SEPOLIA_OPENLEDGER_GENESIS: B256 =
    b256!("d70505d35934dd5bc1387ecd9d4d5986d394d3b392f2ebfa75ebd99368495012");

fn denied(reason: &str) -> PipelineErrorKind {
    PipelineError::Provider(reason.to_string()).crit()
}

pub(crate) fn manifest_digest(opening: &ReserveOpening, amount: u128) -> B256 {
    let mut body = b"OPENLEDGER/SEPOLIA/RESERVE/V1\0".to_vec();
    body.extend_from_slice(&opening.l1.to_be_bytes());
    body.extend_from_slice(&opening.l2.to_be_bytes());
    body.extend_from_slice(opening.genesis.as_slice());
    body.extend_from_slice(&opening.activation_time.to_be_bytes());
    body.extend_from_slice(opening.reserve.as_slice());
    body.extend_from_slice(&U256::from(amount).to_be_bytes::<32>());
    keccak256(body)
}

pub(super) async fn upgrade<P: ChainProvider>(
    cfg: &RollupConfig,
    l1: &mut P,
    parent: L2BlockInfo,
    origin: BlockNumHash,
    timestamp: u64,
) -> Result<Option<Bytes>, PipelineErrorKind> {
    let Some(opening) = &cfg.reserve_opening else {
        return Ok(None);
    };
    if cfg.l1_chain_id != SEPOLIA_L1_CHAIN_ID
        || cfg.l2_chain_id.id() != SEPOLIA_OPENLEDGER_L2_CHAIN_ID
        || opening.l1 != SEPOLIA_L1_CHAIN_ID
        || opening.l2 != SEPOLIA_OPENLEDGER_L2_CHAIN_ID
        || cfg.genesis.l2.hash != SEPOLIA_OPENLEDGER_GENESIS
        || opening.genesis != SEPOLIA_OPENLEDGER_GENESIS
        || cfg.block_time != 2
    {
        return Err(denied("reserve opening: wrong chain or genesis"));
    }
    if opening.activation_time <= cfg.genesis.l2_time
        || (opening.activation_time - cfg.genesis.l2_time) % cfg.block_time != 0
    {
        return Err(denied("reserve opening: invalid activation timestamp"));
    }
    if opening.reserve != address!("4200000000000000000000000000000000000029")
        || opening.amount != SEPOLIA_OPENLEDGER_AMOUNT_STR
    {
        return Err(denied("reserve opening: wrong destination or amount"));
    }
    if opening.safe != address!("B7161EFe2Ee2e45e50F9dD4Fb26a63ea3636C8F3")
        || opening.recorder != address!("0Eab8eA52980164ed7b1820De022eA79DC107ecC")
    {
        return Err(denied("reserve opening: wrong safe or recorder"));
    }
    if opening.approval.is_zero()
        || opening.approval_number <= cfg.genesis.l1.number
        || opening.safe_hash.is_zero()
    {
        return Err(denied("reserve opening: missing L1 approval reference"));
    }
    // Exact OP Stack one-time timestamp boundary: active on the single canonical block where
    // parent.timestamp < activation_time <= next_time. Never fires before or after.
    if !(timestamp >= opening.activation_time && parent.block_info.timestamp < opening.activation_time)
    {
        return Ok(None);
    }
    let digest = manifest_digest(opening, SEPOLIA_OPENLEDGER_AMOUNT);
    verify_receipt(l1, opening, origin, digest).await?;
    let source = UpgradeDepositSource {
        intent: format!("OpenLedger Sepolia 33979006 fixed-supply reserve opening {digest:#x}"),
    };
    let tx = TxDeposit {
        source_hash: source.source_hash(),
        from: opening.reserve,
        to: TxKind::Call(address!("4200000000000000000000000000000000000015")),
        mint: SEPOLIA_OPENLEDGER_AMOUNT,
        value: U256::ZERO,
        gas_limit: GAS,
        is_system_transaction: false,
        input: Bytes::copy_from_slice(&L1_BLOCK_NUMBER_CALLDATA),
    };
    Ok(Some(tx.encoded_2718().into()))
}

async fn verify_receipt<P: ChainProvider>(
    l1: &mut P,
    opening: &ReserveOpening,
    origin: BlockNumHash,
    digest: B256,
) -> Result<(), PipelineErrorKind> {
    if origin.number < opening.approval_number {
        return Err(denied("reserve opening: approval after candidate origin"));
    }
    let mut child = l1.header_by_hash(origin.hash).await.map_err(Into::into)?;
    if child.hash_slow() != origin.hash || child.number != origin.number {
        return Err(denied("reserve opening: origin header mismatch"));
    }
    while child.number > opening.approval_number {
        let key = child.parent_hash;
        let ancestor = l1.header_by_hash(key).await.map_err(Into::into)?;
        if ancestor.hash_slow() != key || ancestor.number.checked_add(1) != Some(child.number) {
            return Err(denied("reserve opening: broken L1 ancestry"));
        }
        child = ancestor;
    }
    if child.hash_slow() != opening.approval {
        return Err(denied("reserve opening: approval outside canonical L1 origin"));
    }
    let receipts = l1.receipts_by_hash(opening.approval).await.map_err(Into::into)?;
    let marker_topic = keccak256(b"ManifestRecorded(bytes32)");
    let safe_topic = keccak256(b"ExecutionSuccess(bytes32,uint256)");
    let mut data = opening.safe_hash.to_vec();
    data.resize(64, 0);
    let matches = receipts
        .iter()
        .filter(|row| {
            let safe = row
                .logs
                .iter()
                .filter(|log| {
                    log.address == opening.safe
                        && log.data.topics() == [safe_topic]
                        && log.data.data.as_ref() == data
                })
                .count();
            let mark = row
                .logs
                .iter()
                .filter(|log| {
                    log.address == opening.recorder
                        && log.data.topics() == [marker_topic, digest]
                        && log.data.data.is_empty()
                })
                .count();
            row.status.coerce_status() && (safe, mark) == (1, 1)
        })
        .count();
    if matches != 1 {
        return Err(denied("reserve opening: expected one successful Safe and recorder receipt"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::TestChainProvider;
    use alloc::vec;
    use alloy_consensus::{Eip658Value, Header, Receipt};
    use alloy_primitives::{Log, LogData, bytes};
    use kona_genesis::ChainGenesis;
    use kona_protocol::BlockInfo;

    const EXPECTED_DIGEST: B256 =
        b256!("5ed33bf6ffcca464d7602bbf502b6ee6b94c9cf9fef4b320d54264fed0a51249");
    const EXPECTED_DEPOSIT_TX: Bytes = bytes!(
        "7ef861a0a3a3f7ca72477f9de8f01c00919e96391175cf0af2ed8c7fe0d2a11ce6434fc39442000000000000000000000000000000000000299442000000000000000000000000000000000000158ad3bccbc8dc278cb8000080830186a080848381f58a"
    );

    #[tokio::test]
    async fn test_sepolia_reserve_opening_go_rust_parity_and_lifecycle() {
        let genesis_l2_time = 1_796_400_624_u64;
        let activation_time = 1_796_963_400_u64;
        let approval_number = 12_313_050_u64;
        let safe_hash = b256!("1111111111111111111111111111111111111111111111111111111111111111");
        let base_parent = b256!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");

        let approval_hdr = Header {
            number: approval_number,
            parent_hash: base_parent,
            timestamp: 1_796_958_000,
            ..Default::default()
        };
        let approval_hash = approval_hdr.hash_slow();

        let opening = ReserveOpening {
            l1: SEPOLIA_L1_CHAIN_ID,
            l2: SEPOLIA_OPENLEDGER_L2_CHAIN_ID,
            genesis: SEPOLIA_OPENLEDGER_GENESIS,
            activation_time,
            reserve: address!("4200000000000000000000000000000000000029"),
            amount: SEPOLIA_OPENLEDGER_AMOUNT_STR.to_string(),
            approval: approval_hash,
            approval_number,
            safe: address!("B7161EFe2Ee2e45e50F9dD4Fb26a63ea3636C8F3"),
            recorder: address!("0Eab8eA52980164ed7b1820De022eA79DC107ecC"),
            safe_hash,
        };

        let digest = manifest_digest(&opening, SEPOLIA_OPENLEDGER_AMOUNT);
        assert_eq!(digest, EXPECTED_DIGEST);

        let mut exec_data = safe_hash.to_vec();
        exec_data.resize(64, 0);
        let valid_receipt = Receipt {
            status: Eip658Value::Eip658(true),
            logs: vec![
                Log {
                    address: opening.recorder,
                    data: LogData::new_unchecked(
                        vec![keccak256(b"ManifestRecorded(bytes32)"), digest],
                        Bytes::new(),
                    ),
                },
                Log {
                    address: opening.safe,
                    data: LogData::new_unchecked(
                        vec![keccak256(b"ExecutionSuccess(bytes32,uint256)")],
                        Bytes::from(exec_data),
                    ),
                },
            ],
            ..Default::default()
        };

        let mut l1 = TestChainProvider::default();
        l1.insert_header(approval_hash, approval_hdr);
        l1.insert_receipts(approval_hash, vec![valid_receipt]);

        let mut cur_hash = approval_hash;
        for n in (approval_number + 1)..=(approval_number + 3) {
            let h = Header {
                number: n,
                parent_hash: cur_hash,
                timestamp: 1_796_958_000 + 12 * (n - approval_number),
                ..Default::default()
            };
            cur_hash = h.hash_slow();
            l1.insert_header(cur_hash, h);
            l1.insert_receipts(cur_hash, vec![]);
        }
        let tip = BlockNumHash { hash: cur_hash, number: approval_number + 3 };

        // Orphaned L1 branch replacing approval_number.
        let alt_hdr = Header {
            number: approval_number,
            parent_hash: base_parent,
            timestamp: 1_796_958_001,
            ..Default::default()
        };
        let alt_hash = alt_hdr.hash_slow();
        l1.insert_header(alt_hash, alt_hdr);
        l1.insert_receipts(alt_hash, vec![]);
        let alt_child = Header {
            number: approval_number + 1,
            parent_hash: alt_hash,
            timestamp: 1_796_958_013,
            ..Default::default()
        };
        let alt_child_hash = alt_child.hash_slow();
        l1.insert_header(alt_child_hash, alt_child);

        let cfg = RollupConfig {
            reserve_opening: Some(opening),
            genesis: ChainGenesis {
                l1: BlockNumHash {
                    hash: b256!("b2c0d7701c927c3c6cad7893ac94aba7d7c56d14761158c812005b0b6823ce21"),
                    number: 12_270_493,
                },
                l2: BlockNumHash { hash: SEPOLIA_OPENLEDGER_GENESIS, number: 0 },
                l2_time: genesis_l2_time,
                ..Default::default()
            },
            block_time: 2,
            l1_chain_id: SEPOLIA_L1_CHAIN_ID,
            l2_chain_id: SEPOLIA_OPENLEDGER_L2_CHAIN_ID.into(),
            ..Default::default()
        };

        // Pre-activation: None
        let pre_parent = L2BlockInfo {
            block_info: BlockInfo { timestamp: activation_time - 4, ..Default::default() },
            l1_origin: tip,
            seq_num: 1,
        };
        assert_eq!(upgrade(&cfg, &mut l1, pre_parent, tip, activation_time - 2).await.unwrap(), None);

        // Activation block: exact EIP-2718 bytes matching Go op-node byte-for-byte!
        let act_parent = L2BlockInfo {
            block_info: BlockInfo { timestamp: activation_time - 2, ..Default::default() },
            l1_origin: tip,
            seq_num: 2,
        };
        let encoded = upgrade(&cfg, &mut l1, act_parent, tip, activation_time).await.unwrap().unwrap();
        assert_eq!(encoded, EXPECTED_DEPOSIT_TX);

        // Post-activation: None
        let post_parent = L2BlockInfo {
            block_info: BlockInfo { timestamp: activation_time, ..Default::default() },
            l1_origin: tip,
            seq_num: 3,
        };
        assert_eq!(upgrade(&cfg, &mut l1, post_parent, tip, activation_time + 2).await.unwrap(), None);

        // Orphaned approval: Critical error
        let alt_origin = BlockNumHash { hash: alt_child_hash, number: approval_number + 1 };
        let err = upgrade(&cfg, &mut l1, act_parent, alt_origin, activation_time).await.unwrap_err();
        assert!(matches!(err, PipelineErrorKind::Critical(_)), "expected Critical, got {err:?}");
    }
}
