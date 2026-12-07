//! AltLayer devnet verifier. Cryptographic decisions match Geth PR #36137, commit 937a8408.
use ::lean_sphincs::{LeanSphincsPublicKey, LeanSphincsSignature, SIG_SIZE, verify};
use revm::{
    precompile::{PrecompileHalt, PrecompileOutput, PrecompileResult, u64_to_address},
    primitives::{Address, Bytes},
};

/// Experimental template address, distinct from Ethereum's claim-only protocol verifier.
pub const ADDRESS: Address = u64_to_address(0x010001);
/// Fixed execution charge for this version, including malformed inputs.
pub const GAS: u64 = 13_200;

pub(super) fn run(input: &[u8], gas_limit: u64, reservoir: u64) -> PrecompileResult {
    if gas_limit < GAS {
        return Ok(PrecompileOutput::halt(PrecompileHalt::OutOfGas, reservoir));
    }
    let valid = verify_wire(input);
    let mut word = [0u8; 32];
    word[31] = u8::from(valid);
    Ok(PrecompileOutput::new(GAS, Bytes::copy_from_slice(&word), reservoir))
}

fn verify_wire(input: &[u8]) -> bool {
    let Some((key, rest)) = input.split_first_chunk::<32>() else { return false };
    let Some((message, proof)) = rest.split_first_chunk::<32>() else { return false };
    let Ok(signature) = <&[u8; SIG_SIZE]>::try_from(proof) else { return false };
    verify(
        &LeanSphincsPublicKey::from_bytes(key),
        message,
        &LeanSphincsSignature::from_bytes(signature),
    )
}
