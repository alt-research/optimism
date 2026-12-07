//! Test the fork registration, ABI and Geth reference corpus at the EVM boundary.
use std::io::Read;

use alloy_primitives::hex;
use flate2::read::GzDecoder;
use op_revm::{
    OpSpecId,
    precompiles::{
        lean_sphincs::{ADDRESS, GAS},
        precompiles_for_block,
    },
};
use revm::precompile::PrecompileHalt;
use serde::Deserialize;

#[derive(Deserialize)]
struct Vector {
    name: String,
    input: String,
    expected: bool,
}

#[test]
fn alt_pq_fork_overlay_preserves_existing_registries() {
    for spec in [OpSpecId::BEDROCK, OpSpecId::FJORD, OpSpecId::KARST, OpSpecId::LAGOON] {
        let before = precompiles_for_block(spec, false);
        let after = precompiles_for_block(spec, true);
        assert!(before.get(&ADDRESS).is_none());
        assert_eq!(after.addresses().count(), before.addresses().count() + 1);
        for address in before.addresses() {
            assert_eq!(before.get(address).unwrap().id(), after.get(address).unwrap().id());
        }
        assert!(after.get(&ADDRESS).is_some());
        assert!(precompiles_for_block(spec, false).get(&ADDRESS).is_none());
    }
}

#[test]
fn alt_pq_geth_vectors_and_gas() {
    let mut json = String::new();
    GzDecoder::new(&include_bytes!("fixtures/leansphincs/verify.json.gz")[..])
        .read_to_string(&mut json)
        .unwrap();
    let vectors: Vec<Vector> = serde_json::from_str(&json).unwrap();
    assert_eq!(vectors.len(), 26);
    let verifier = precompiles_for_block(OpSpecId::FJORD, true).get(&ADDRESS).unwrap();
    for vector in vectors {
        let data = hex::decode(vector.input).unwrap();
        let result = verifier.execute(&data, GAS, 17).unwrap();
        let mut word = [0u8; 32];
        word[31] = u8::from(vector.expected);
        assert!(result.is_success(), "{}", vector.name);
        assert_eq!(result.bytes.as_ref(), &word, "{}", vector.name);
        assert_eq!(result.gas_used, GAS);
        assert_eq!(result.reservoir, 17);
    }
    for input in [&[][..], &include_bytes!("fixtures/leansphincs/known-answer.bin")[..]] {
        let result = verifier.execute(input, GAS - 1, 17).unwrap();
        assert_eq!(result.halt_reason(), Some(&PrecompileHalt::OutOfGas));
    }
}
