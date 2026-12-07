# Optional leanSPHINCS verification on an AltLayer rollup

This template adds a wallet-callable signature verifier for private/devnet testing. A rollup opts in at a specific L2 block timestamp. Set the same integer in both its execution genesis and rollup configuration:

| File | JSON path | Example |
|---|---|---|
| Execution genesis | `config.altPqTime` | `1800000000` |
| op-node / Kona rollup config | `alt_pq_time` | `1800000000` |

An omitted or null field disables the verifier. Zero activates it from genesis. For a future activation on an existing chain, distribute matching execution and proof configurations and upgrade clients before the timestamp. The base OP fork continues to determine all other precompiles and execution rules. Check for any pre-existing use of the template address before scheduling it.

## Contract interface

Use `STATICCALL` to `0x0000000000000000000000000000000000010001` with packed raw bytes, without a Solidity selector. The input is the 32-byte public key, the 32-byte message, then the 7,740-byte signature. With at least 13,200 execution gas, the verifier returns a 32-byte word containing 1 for a valid signature or 0 for invalid input, including incorrect lengths. With less gas the call fails out of gas. EVM calldata, memory and call overhead are additional costs. A wallet must check the call success flag, the exact 32-byte result length and the value 1.

The address and gas are experimental template parameters. The byte-level verification reference is [Geth PR #36137 at 937a8408](https://github.com/ethereum/go-ethereum/tree/937a84088dc0c7e6e630a47a65e1b0898107e25f/crypto/leansphincs). The Rust verifier pins [leanVM 17cb5cc6](https://github.com/leanEthereum/leanVM/tree/17cb5cc6bb9af2321cfff3a50ccbeaf612e0113b/crates/lean_sphincs), with its default features disabled. The Ethereum frame verifier at `0x81a3` in the separate Bogota proposal is claim-only and has different call semantics.

The signature authorizes the supplied message digest. Account code must bind its chain, account, replay nonce and intended operation to that digest. This feature only covers accounts that explicitly call the verifier. Scope excludes signer or wallet key custody, native PQ envelopes, batch signature stripping, L1 keys and governance migration.

## Replaying activation

For a custom chain, configure the native client, batch builder and proof-program rollup input from the same chain parameters. Use a matching guest prestate before enabling a proof game. Tests exercise the Geth verification vectors, out-of-gas behavior, normal code already present at the address before activation, independent chain schedules, activation and replay back to a pre-activation block. From `rust/`:

```sh
cargo test --locked -p op-revm --test lean_sphincs
cargo test --locked -p reth-optimism-chainspec -p reth-optimism-evm -p kona-client --lib alt_pq
cargo run --locked -p kona-client --no-default-features --features alt-pq-conformance --bin alt-pq-conformance
```

The opt-in `alt-pq-conformance` binary also builds for the normal `kona/docker/cannon/mips64-unknown-none.json` target with the pinned nightly, `-Zbuild-std=core,alloc -Zjson-target-spec` and MIPS64 build flags used by the Kona client. It runs the same activation/chain/replay fixture in Cannon without a live network.
