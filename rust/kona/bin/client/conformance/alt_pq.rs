//! Bounded Cannon test of the actual native and proof EVM factories, using the template schedule.
#![no_std]
#![cfg_attr(any(target_arch = "mips64", target_arch = "riscv64"), no_main)]
extern crate alloc;

mod alt_xmss_block;

#[path = "../../../../op-revm/tests/fixtures/leanxmss/mod.rs"]
mod xmss_vectors;

use alloc::string::String;
use alloy_evm::{Evm, EvmEnv, EvmFactory};
use alloy_op_evm::{OpEvmFactory, OpTx};
use alloy_primitives::{Address, Bytes, U256};
use kona_client::fpvm_evm::FpvmOpEvmFactory;
use kona_genesis::{AltPqSchedule, RollupConfig};
use kona_preimage::{HintWriter, OracleReader};
use kona_std_fpvm::{FileChannel, FileDescriptor};
use kona_std_fpvm_proc::client_entry;
use op_revm::{
    OpSpecId,
    precompiles::{lean_sphincs::ADDRESS, lean_xmss},
};
use revm::{
    context::{BlockEnv, CfgEnv},
    database::EmptyDB,
};

#[client_entry]
fn main() -> Result<(), String> {
    let mut rollup = RollupConfig::default();
    rollup.l2_chain_id = 901.into();
    rollup.hardforks.alt_pq_time = Some(100);
    rollup.hardforks.alt_xmss_time = Some(105);
    let hint =
        HintWriter::new(FileChannel::new(FileDescriptor::HintRead, FileDescriptor::HintWrite));
    let oracle = OracleReader::new(FileChannel::new(
        FileDescriptor::PreimageRead,
        FileDescriptor::PreimageWrite,
    ));
    let guest =
        FpvmOpEvmFactory::new(hint, oracle).with_alt_pq(AltPqSchedule::from_configs([&rollup]));
    let wire = include_bytes!("../../../../op-revm/tests/fixtures/leansphincs/known-answer.bin");
    for (chain, time, enabled) in
        [(901, 99, false), (901, 100, true), (902, 100, false), (901, 99, false)]
    {
        let execution =
            OpEvmFactory::<OpTx>::default().with_alt_pq_time((chain == 901).then_some(100));
        let env = EvmEnv::new(
            CfgEnv::new_with_spec(OpSpecId::FJORD).with_chain_id(chain),
            BlockEnv { timestamp: U256::from(time), ..Default::default() },
        );
        for valid in [true, false] {
            let mut message = wire.to_vec();
            if !valid {
                message[32] ^= 1;
            }
            let input = Bytes::from(message);
            let a = execution
                .create_evm(EmptyDB::default(), env.clone())
                .transact_system_call(Address::ZERO, ADDRESS, input.clone())
                .unwrap();
            let b = guest
                .create_evm(EmptyDB::default(), env.clone())
                .transact_system_call(Address::ZERO, ADDRESS, input)
                .unwrap();
            let mut word = [0u8; 32];
            word[31] = u8::from(valid);
            assert_eq!(
                a.result.output().unwrap().as_ref(),
                if enabled { &word[..] } else { &[][..] }
            );
            assert_eq!(a.result, b.result);
            assert_eq!(a.state, b.state);
        }
        kona_std_fpvm::io::print(&alloc::format!(
            "alt-pq chain={chain} time={time} active={enabled} positive/negative and state parity passed\n"
        ));
    }
    // Run all official cases in both factories at the activation block. No oracle hints
    // accelerate XMSS: both verifier invocations execute inside the guest when built for Cannon.
    let execution =
        OpEvmFactory::<OpTx>::default().with_alt_pq_time(Some(100)).with_alt_xmss_time(Some(105));
    let mut counts = [0; 3];
    for (name, input, expected) in xmss_vectors::cases() {
        let env = EvmEnv::new(
            CfgEnv::new_with_spec(OpSpecId::FJORD).with_chain_id(901),
            BlockEnv { timestamp: U256::from(105), ..Default::default() },
        );
        let a = execution
            .create_evm(EmptyDB::default(), env.clone())
            .transact_system_call(Address::ZERO, lean_xmss::ADDRESS, Bytes::from_static(input))
            .unwrap();
        let b = guest
            .create_evm(EmptyDB::default(), env)
            .transact_system_call(Address::ZERO, lean_xmss::ADDRESS, Bytes::from_static(input))
            .unwrap();
        let mut word = [0; 32];
        word[31] = u8::from(expected.unwrap_or(false));
        assert_eq!(a.result.output().unwrap().as_ref(), &word[..], "{name}");
        assert_eq!(a.result, b.result, "{name}");
        assert_eq!(a.state, b.state, "{name}");
        counts[match expected {
            Some(true) => 0,
            Some(false) => 1,
            None => 2,
        }] += 1;
    }
    assert_eq!(counts, [4, 32, 4]);
    kona_std_fpvm::io::print(
        "alt-xmss chain=901 time=105 all 40 EthLib cases and state parity passed\n",
    );
    alt_xmss_block::check();
    Ok::<(), String>(())
}
