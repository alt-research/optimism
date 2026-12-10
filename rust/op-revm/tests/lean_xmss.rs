//! Verify the template ABI, activation and fixed fee with all pinned leanXMSS verification cases.
#[path = "fixtures/leanxmss/mod.rs"]
mod vectors;

use op_revm::{
    OpSpecId,
    precompiles::{
        AltVerifiers, lean_sphincs,
        lean_xmss::{ADDRESS, GAS},
        precompiles_for_verifiers,
    },
};
use revm::precompile::PrecompileHalt;

#[test]
fn alt_xmss_registration_is_independent_and_preserves_base_addresses() {
    for spec in [OpSpecId::BEDROCK, OpSpecId::FJORD, OpSpecId::KARST, OpSpecId::LAGOON] {
        let base = precompiles_for_verifiers(spec, Default::default());
        assert!(base.get(&ADDRESS).is_none());
        for sphincs in [false, true] {
            for xmss in [false, true] {
                let registry = precompiles_for_verifiers(
                    spec,
                    AltVerifiers { sphincs, xmss, sphincs_v2: false },
                );
                assert_eq!(registry.get(&ADDRESS).is_some(), xmss);
                assert_eq!(registry.addresses_set().contains(&ADDRESS), xmss);
                assert_eq!(registry.get(&lean_sphincs::ADDRESS).is_some(), sphincs);
                assert_eq!(
                    registry.addresses().count(),
                    base.addresses().count() + usize::from(sphincs) + usize::from(xmss)
                );
                for address in base.addresses() {
                    assert_eq!(
                        registry.get(address).unwrap().id(),
                        base.get(address).unwrap().id()
                    );
                }
            }
        }
    }
}

#[test]
fn alt_xmss_ethlib_vectors_and_gas() {
    let registry = precompiles_for_verifiers(
        OpSpecId::FJORD,
        AltVerifiers { xmss: true, ..Default::default() },
    );
    let verifier = registry.get(&ADDRESS).unwrap();
    let mut counts = [0; 3];
    for (name, wire, expected) in vectors::cases() {
        counts[match expected {
            Some(true) => 0,
            Some(false) => 1,
            None => 2,
        }] += 1;
        let result = verifier.execute(wire, GAS, 17).unwrap();
        let mut word = [0; 32];
        word[31] = u8::from(expected.unwrap_or(false));
        assert!(result.is_success(), "{name}");
        assert_eq!(result.bytes.as_ref(), &word, "{name}");
        assert_eq!((result.gas_used, result.reservoir), (GAS, 17), "{name}");
        let underfunded = verifier.execute(wire, GAS - 1, 17).unwrap();
        assert_eq!(underfunded.halt_reason(), Some(&PrecompileHalt::OutOfGas), "{name}");
    }
    assert_eq!(counts, [4, 32, 4]);
}
