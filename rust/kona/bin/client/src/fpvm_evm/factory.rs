//! [`EvmFactory`] implementation for the EVM in the FPVM environment.

use super::{precompiles::OpFpvmPrecompiles, tx::FpvmOpTx};
use alloy_evm::{Database, EvmEnv, EvmFactory};
use alloy_op_evm::{
    OpEvm, OpEvmContext, OpTx, OpTxError,
    post_exec::{
        PostExecEvmFactoryHooks, PostExecExecutedTx, PostExecTxContext, RevertToCheckpointError,
    },
};
use kona_preimage::{HintWriterClient, PreimageOracleClient};
use op_revm::{L1BlockInfo, OpBuilder, OpHaltReason, OpSpecId, OpTransaction};
use revm::{
    Context, Inspector, MainContext,
    context::{BlockEnv, CfgEnv, DBErrorMarker, result::EVMError},
    inspector::NoOpInspector,
};

/// Factory producing [`OpEvm`]s with FPVM-accelerated precompile overrides enabled.
#[derive(Debug, Clone)]
pub struct FpvmOpEvmFactory<H, O> {
    /// The hint writer.
    hint_writer: H,
    /// The oracle reader.
    oracle_reader: O,
    /// Configured activation timestamps keyed by L2 chain ID (including super-root replays).
    alt_pq: kona_genesis::AltPqSchedule,
}

impl<H, O> FpvmOpEvmFactory<H, O>
where
    H: HintWriterClient + Clone + Send + Sync,
    O: PreimageOracleClient + Clone + Send + Sync,
{
    /// Creates a new [`FpvmOpEvmFactory`].
    pub fn new(hint_writer: H, oracle_reader: O) -> Self {
        Self { hint_writer, oracle_reader, alt_pq: Default::default() }
    }

    /// Supplies explicitly configured chain schedules from the proof boot input.
    pub fn with_alt_pq(mut self, schedule: kona_genesis::AltPqSchedule) -> Self {
        self.alt_pq = schedule;
        self
    }

    /// Returns a reference to the inner [`HintWriterClient`].
    pub fn hint_writer(&self) -> &H {
        &self.hint_writer
    }

    /// Returns a reference to the inner [`PreimageOracleClient`].
    pub fn oracle_reader(&self) -> &O {
        &self.oracle_reader
    }
}

impl<H, O> PostExecEvmFactoryHooks for FpvmOpEvmFactory<H, O>
where
    H: HintWriterClient + Clone + Send + Sync + 'static,
    O: PreimageOracleClient + Clone + Send + Sync + 'static,
{
    type Checkpoint = ();

    fn begin_post_exec_tx<DB, I>(evm: &mut Self::Evm<DB, I>, ctx: PostExecTxContext)
    where
        DB: Database,
        I: Inspector<Self::Context<DB>>,
    {
        evm.begin_post_exec_tx(ctx);
    }

    fn take_last_post_exec_tx_result<DB, I>(evm: &mut Self::Evm<DB, I>) -> PostExecExecutedTx
    where
        DB: Database,
        I: Inspector<Self::Context<DB>>,
    {
        evm.take_last_post_exec_tx_result()
    }

    fn refund_checkpoint<DB, I>(evm: &mut Self::Evm<DB, I>) -> Self::Checkpoint
    where
        DB: Database,
        I: Inspector<Self::Context<DB>>,
    {
        evm.refund_checkpoint()
    }

    fn revert_refund_checkpoint<DB, I>(
        evm: &mut Self::Evm<DB, I>,
        checkpoint: Self::Checkpoint,
    ) -> Result<(), RevertToCheckpointError>
    where
        DB: Database,
        I: Inspector<Self::Context<DB>>,
    {
        evm.revert_refund_checkpoint(checkpoint)
    }
}

impl<H, O> EvmFactory for FpvmOpEvmFactory<H, O>
where
    H: HintWriterClient + Clone + Send + Sync + 'static,
    O: PreimageOracleClient + Clone + Send + Sync + 'static,
{
    type Evm<DB: Database, I: Inspector<OpEvmContext<DB>>> =
        OpEvm<DB, I, OpFpvmPrecompiles<H, O>, FpvmOpTx>;
    type Context<DB: Database> = OpEvmContext<DB>;
    type Tx = FpvmOpTx;
    type Error<DBError: DBErrorMarker> = EVMError<DBError, OpTxError>;
    type HaltReason = OpHaltReason;
    type Spec = OpSpecId;
    type Precompiles = OpFpvmPrecompiles<H, O>;
    type BlockEnv = BlockEnv;

    fn create_evm<DB: Database>(
        &self,
        db: DB,
        input: EvmEnv<OpSpecId>,
    ) -> Self::Evm<DB, NoOpInspector> {
        let spec_id = *input.spec_id();
        let alt_pq = self.alt_pq.verifiers_at(input.cfg_env.chain_id, input.block_env.timestamp);
        let revm_evm = Context::mainnet()
            .with_tx(OpTx(OpTransaction::builder().build_fill()))
            .with_cfg(CfgEnv::new_with_spec(OpSpecId::BEDROCK))
            .with_chain(L1BlockInfo::default())
            .with_db(db)
            .with_block(input.block_env)
            .with_cfg(input.cfg_env)
            .build_op_with_inspector(NoOpInspector {})
            .with_precompiles(OpFpvmPrecompiles::for_block(
                spec_id,
                alt_pq,
                self.hint_writer.clone(),
                self.oracle_reader.clone(),
            ));

        OpEvm::new(revm_evm, false)
    }

    fn create_evm_with_inspector<DB: Database, I: Inspector<Self::Context<DB>>>(
        &self,
        db: DB,
        input: EvmEnv<OpSpecId>,
        inspector: I,
    ) -> Self::Evm<DB, I> {
        let spec_id = *input.spec_id();
        let alt_pq = self.alt_pq.verifiers_at(input.cfg_env.chain_id, input.block_env.timestamp);
        let revm_evm = Context::mainnet()
            .with_tx(OpTx(OpTransaction::builder().build_fill()))
            .with_cfg(CfgEnv::new_with_spec(OpSpecId::BEDROCK))
            .with_chain(L1BlockInfo::default())
            .with_db(db)
            .with_block(input.block_env)
            .with_cfg(input.cfg_env)
            .build_op_with_inspector(inspector)
            .with_precompiles(OpFpvmPrecompiles::for_block(
                spec_id,
                alt_pq,
                self.hint_writer.clone(),
                self.oracle_reader.clone(),
            ));

        OpEvm::new(revm_evm, true)
    }
}

#[cfg(test)]
mod alt_pq_tests {
    use super::*;
    use alloy_evm::Evm;
    use alloy_op_evm::OpEvmFactory;
    use alloy_primitives::{Address, Bytes, U256};
    use kona_genesis::{AltPqSchedule, RollupConfig};
    use kona_preimage::{BidirectionalChannel, HintWriter, OracleReader};
    use op_revm::precompiles::lean_sphincs::ADDRESS;
    use revm::{
        bytecode::Bytecode,
        database::{CacheDB, EmptyDB},
        state::AccountInfo,
    };

    fn fixture_db(address: Address) -> CacheDB<EmptyDB> {
        let mut db = CacheDB::new(EmptyDB::default());
        // The address is an ordinary account before activation and after rolling back.
        // Return 42 to distinguish dispatch to existing code from an empty-account call.
        let code = Bytecode::new_raw(Bytes::from_static(&[
            0x60, 42, 0x60, 0, 0x52, 0x60, 32, 0x60, 0, 0xf3,
        ]));
        db.insert_account_info(
            address,
            AccountInfo { code_hash: code.hash_slow(), code: Some(code), ..Default::default() },
        );
        db
    }

    #[test]
    fn alt_pq_native_and_cannon_evm_follow_each_chains_block_time() {
        let mut cfg = RollupConfig::default();
        cfg.l2_chain_id = 901.into();
        cfg.hardforks.alt_pq_time = Some(100);
        let hints = HintWriter::new(BidirectionalChannel::new().unwrap().client);
        let oracle = OracleReader::new(BidirectionalChannel::new().unwrap().client);
        let proof =
            FpvmOpEvmFactory::new(hints, oracle).with_alt_pq(AltPqSchedule::from_configs([&cfg]));
        let wire =
            include_bytes!("../../../../../op-revm/tests/fixtures/leansphincs/known-answer.bin");
        for (chain, time, active) in [
            (901, 99, false),
            (901, 100, true),
            (901, 101, true),
            (902, 101, false),
            (901, 99, false),
        ] {
            let native =
                OpEvmFactory::<OpTx>::default().with_alt_pq_time((chain == 901).then_some(100));
            let env = EvmEnv::new(
                CfgEnv::new_with_spec(OpSpecId::FJORD).with_chain_id(chain),
                BlockEnv { timestamp: U256::from(time), ..Default::default() },
            );
            for valid in [true, false] {
                let mut data = wire.to_vec();
                if !valid {
                    data[32] ^= 1;
                }
                let input = Bytes::from(data);
                let a = native
                    .create_evm(fixture_db(ADDRESS), env.clone())
                    .transact_system_call(Address::ZERO, ADDRESS, input.clone())
                    .unwrap();
                let b = proof
                    .create_evm(fixture_db(ADDRESS), env.clone())
                    .transact_system_call(Address::ZERO, ADDRESS, input)
                    .unwrap();
                assert_eq!(a.result, b.result);
                assert_eq!(a.state, b.state);
                let mut word = [0u8; 32];
                word[31] = if active { u8::from(valid) } else { 42 };
                assert!(a.result.is_success());
                assert_eq!(a.result.output().unwrap().as_ref(), &word[..]);
            }
        }
    }
    #[test]
    fn alt_sphincs_v2_native_and_cannon_evm_follow_each_chains_block_time() {
        let mut cfg = RollupConfig::default();
        cfg.l2_chain_id = 901.into();
        cfg.hardforks.alt_sphincs_v2_time = Some(100);
        let hints = HintWriter::new(BidirectionalChannel::new().unwrap().client);
        let oracle = OracleReader::new(BidirectionalChannel::new().unwrap().client);
        let proof =
            FpvmOpEvmFactory::new(hints, oracle).with_alt_pq(AltPqSchedule::from_configs([&cfg]));
        let v2_address = alloy_primitives::address!("0000000000000000000000000000000000010003");
        let wire =
            &include_bytes!("../../../../../op-revm/tests/fixtures/lean_sphincs_v2.bin")[1..5719];

        for (chain, time, active) in [
            (901, 99, false),
            (901, 100, true),
            (901, 101, true),
            (902, 101, false),
            (901, 99, false),
        ] {
            let native = OpEvmFactory::<OpTx>::default()
                .with_alt_sphincs_v2_time((chain == 901).then_some(100));
            let env = EvmEnv::new(
                CfgEnv::new_with_spec(OpSpecId::FJORD).with_chain_id(chain),
                BlockEnv { timestamp: U256::from(time), ..Default::default() },
            );
            for valid in [true, false] {
                let mut data = wire.to_vec();
                if !valid {
                    data[36] ^= 1;
                }
                let input = Bytes::from(data);
                let a = native
                    .create_evm(fixture_db(v2_address), env.clone())
                    .transact_system_call(Address::ZERO, v2_address, input.clone())
                    .unwrap();
                let b = proof
                    .create_evm(fixture_db(v2_address), env.clone())
                    .transact_system_call(Address::ZERO, v2_address, input)
                    .unwrap();
                assert_eq!(a.result, b.result);
                assert_eq!(a.state, b.state);
                let mut word = [0u8; 32];
                word[31] = if active { u8::from(valid) } else { 42 };
                assert!(a.result.is_success());
                assert_eq!(a.result.output().unwrap().as_ref(), &word[..]);
            }
        }
    }
}
