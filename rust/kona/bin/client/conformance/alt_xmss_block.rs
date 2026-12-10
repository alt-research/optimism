//! Compare native and FPVM output roots for synthetic Fjord blocks containing a verifier call.
use alloc::{string::String, vec, vec::Vec};
use alloy_consensus::Header;
use alloy_eips::eip2718::Encodable2718;
use alloy_op_evm::{OpEvmFactory, OpTx, block::OpAlloyReceiptBuilder};
use alloy_primitives::{Address, B256, Bytes, Sealable, TxKind, U256, keccak256};
use alloy_rpc_types_engine::PayloadAttributes;
use kona_client::fpvm_evm::FpvmOpEvmFactory;
use kona_executor::{StatelessL2Builder, TrieDBProvider};
use kona_genesis::RollupConfig;
use kona_mpt::{NoopTrieHinter, TrieNode, TrieProvider};
use kona_preimage::{HintWriter, OracleReader};
use kona_std_fpvm::{FileChannel, FileDescriptor};
use op_alloy_consensus::{OpTxEnvelope, TxDeposit};
use op_alloy_rpc_types_engine::OpPayloadAttributes;

#[derive(Clone, Debug)]
struct EmptyParentWitness {
    gate: Bytes,
}
impl TrieProvider for EmptyParentWitness {
    type Error = String;
    fn trie_node_by_hash(&self, hash: B256) -> Result<TrieNode, String> {
        if hash == keccak256([0x80]) {
            Ok(TrieNode::Empty)
        } else {
            Err(alloc::format!("unexpected trie preimage {hash}"))
        }
    }
}
impl TrieDBProvider for EmptyParentWitness {
    fn bytecode_by_hash(&self, hash: B256) -> Result<Bytes, String> {
        if keccak256(&self.gate) == hash {
            return Ok(self.gate.clone());
        }
        if hash == keccak256([]) {
            return Ok(Bytes::new());
        }
        Err(alloc::format!("unexpected code hash {hash}"))
    }
    fn header_by_hash(&self, hash: B256) -> Result<Header, String> {
        Err(alloc::format!("unexpected header hash {hash}"))
    }
}

fn gate_contract(target: Address) -> (Bytes, Bytes) {
    // Bubble failure and check the return word. Only true stores one in slot zero.
    let mut code = vec![0x36, 0x5f, 0x5f, 0x37, 0x60, 0x20, 0x5f, 0x36, 0x5f, 0x73];
    code.extend_from_slice(target.as_slice());
    code.extend_from_slice(&[0x5a, 0xfa, 0x15, 0x60]);
    let first = code.len();
    code.extend_from_slice(&[0, 0x57]);
    code.extend_from_slice(&[0x3d, 0x60, 32, 0x14, 0x15, 0x60]);
    let second = code.len();
    code.extend_from_slice(&[0, 0x57]);
    code.extend_from_slice(&[0x5f, 0x51, 0x60, 1, 0x14, 0x15, 0x60]);
    let third = code.len();
    code.extend_from_slice(&[0, 0x57]);
    code.extend_from_slice(&[0x60, 1, 0x5f, 0x55, 0]);
    let bad = code.len() as u8;
    for offset in [first, second, third] {
        code[offset] = bad;
    }
    code.extend_from_slice(&[0x5b, 0x5f, 0x5f, 0xfd]);
    let len = code.len() as u8;
    let mut init = vec![0x60, len, 0x60, 10, 0x5f, 0x39, 0x60, len, 0x5f, 0xf3];
    init.extend_from_slice(&code);
    (init.into(), code.into())
}
pub(super) fn check() {
    for activation in [None, Some(102), Some(103)] {
        check_verifier(activation);
    }
}

fn check_verifier(activation: Option<u64>) {
    let account = Address::with_last_byte(0x76);
    let gate = account.create(0);
    let (gate_init, gate_runtime) = gate_contract(op_revm::precompiles::lean_xmss::ADDRESS);
    let calldata = include_bytes!("../../../../op-revm/tests/fixtures/leanxmss/known-answer.bin");
    let mut wrong = *calldata;
    wrong[32] ^= 1;
    let msg_passer = alloy_primitives::address!("4200000000000000000000000000000000000016");
    let witness = EmptyParentWitness { gate: gate_runtime };
    let cfg = RollupConfig {
        block_time: 2,
        hardforks: kona_genesis::HardForkConfig {
            fjord_time: Some(0),
            alt_xmss_time: activation,
            alt_sphincs_v2_time: None,
            ..Default::default()
        },
        ..Default::default()
    };
    let parent = Header {
        number: 0,
        timestamp: 100,
        gas_limit: 30_000_000,
        base_fee_per_gas: Some(1),
        state_root: keccak256([0x80]),
        ..Default::default()
    }
    .seal_slow();
    let mut prev = None;
    for (name, data, allowed) in [("valid", calldata, true), ("wrong", &wrong, false)] {
        let envelopes: Vec<_> = [
            (TxKind::Create, gate_init.clone(), 0),
            (TxKind::Call(msg_passer), Bytes::new(), 1),
            (TxKind::Call(gate), Bytes::copy_from_slice(data), 0),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, (to, input, value))| {
            OpTxEnvelope::from(TxDeposit {
                source_hash: B256::with_last_byte(i as u8 + 5),
                from: account,
                to,
                mint: U256::from(value),
                value: U256::from(value),
                gas_limit: 6_000_000,
                is_system_transaction: false,
                input,
            })
            .encoded_2718()
            .into()
        })
        .collect();
        let attrs = OpPayloadAttributes {
            payload_attributes: PayloadAttributes {
                timestamp: 102,
                prev_randao: B256::ZERO,
                suggested_fee_recipient: Address::with_last_byte(0x3c),
                withdrawals: Some(vec![]),
                parent_beacon_block_root: Some(B256::ZERO),
                slot_number: None,
                target_gas_limit: None,
            },
            transactions: Some(envelopes),
            no_tx_pool: Some(true),
            gas_limit: Some(30_000_000),
            eip_1559_params: None,
            min_base_fee: None,
        };
        let mut baseline = StatelessL2Builder::new(
            &cfg,
            OpEvmFactory::<OpTx>::default().with_alt_xmss_time(cfg.hardforks.alt_xmss_time),
            OpAlloyReceiptBuilder::default(),
            witness.clone(),
            NoopTrieHinter,
            parent.clone(),
        );
        let a = baseline.build_block(attrs.clone()).unwrap();
        let out_a = baseline.compute_output_root().unwrap();
        let h =
            HintWriter::new(FileChannel::new(FileDescriptor::HintRead, FileDescriptor::HintWrite));
        let o = OracleReader::new(FileChannel::new(
            FileDescriptor::PreimageRead,
            FileDescriptor::PreimageWrite,
        ));
        let mut guest = StatelessL2Builder::new(
            &cfg,
            alloy_op_evm::post_exec::PostExecEvmFactoryAdapter::new(
                FpvmOpEvmFactory::new(h, o)
                    .with_alt_pq(kona_genesis::AltPqSchedule::from_configs([&cfg])),
            ),
            OpAlloyReceiptBuilder::default(),
            witness.clone(),
            NoopTrieHinter,
            parent.clone(),
        );
        let b = guest.build_block(attrs).unwrap();
        let out_b = guest.compute_output_root().unwrap();
        let statuses: Vec<_> =
            b.execution_result.receipts.iter().map(|receipt| receipt.status()).collect();
        let allowed = allowed && activation == Some(102);
        assert_eq!(statuses, vec![true, true, allowed]);
        assert_eq!(a.header, b.header);
        assert_eq!(out_a, out_b);
        if let Some(earlier) = prev
            && activation == Some(102)
        {
            assert_ne!(earlier, b.header.state_root);
        }
        prev = Some(b.header.state_root);
        kona_std_fpvm::io::print(&alloc::format!(
            "alt-xmss-block {name} activation={activation:?} gas={} block={} state={} receipts={} output={} accepted={allowed}\n",
            b.header.gas_used,
            b.header.seal(),
            b.header.state_root,
            b.header.receipts_root,
            out_b
        ));
    }
}
