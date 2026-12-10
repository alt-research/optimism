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

## Optional leanXMSS verifier

The template also supports two-layer leanXMSS from leanVM `bindings-v0.19.2`. Set the same integer L2 timestamp in execution genesis `config.altXmssTime` and rollup config `alt_xmss_time`. Missing or null disables XMSS, and zero enables it from genesis. The existing leanSPHINCS schedule is independent. Before activation, calls to the address use normal EVM account semantics.

Call `0x0000000000000000000000000000000000010002` with `STATICCALL`. The 2,468 raw input bytes consist of the 32-byte public key (16-byte Merkle root followed by 16 public parameter bytes), the 32-byte message digest, and the 2,404-byte signature. The signature starts with its own four-byte little-endian leaf index and carries the bottom and top subtree signatures. The return word and gas rules are the same as above. Gas for the precompile alone is fixed at 13,200, including invalid lengths. This experimental price reuses the leanSPHINCS template charge. The pinned library counts 186 Keccak-f permutations per accepted XMSS verification and 515 for leanSPHINCS. Production pricing requires separate benchmarking. [leanXMSS specification](https://github.com/leanEthereum/leanVM/blob/17cb5cc6bb9af2321cfff3a50ccbeaf612e0113b/doc/lean_xmss/main.tex) · [leanSPHINCS specification](https://github.com/leanEthereum/leanVM/blob/17cb5cc6bb9af2321cfff3a50ccbeaf612e0113b/doc/lean_sphincs/main.tex)

A signer must use each leaf for at most one message and durably advance its index before releasing the signature. The verifier checks the signature only. Wallet authorization still needs a domain-bound digest and a replay nonce, and repeated verification of the same signature succeeds.

From `rust/`, run `cargo test --locked -p op-revm --test lean_xmss` and the `alt-pq-conformance` command above. The latter compares every pinned EthLib verification case through the native and Kona proof EVM factories and replays synthetic one-block activations with a contract checking the return value. The same target runs inside Cannon MIPS64. The block fixture supplies transactions and an empty parent state locally. A deployment must separately test L1 derivation, the configured game and its matching absolute prestate.

In the December 7 release-branch run, Cannon exited successfully after 99,842,581 MIPS64 steps for the full test program. The host and Cannon agreed on block, state, receipt and output roots for all six blocks. For the activation block, the valid message produced output root `0x2ad1aae85d19f002bb864f8ff278f82b5946fa4d23775f47dad9f793b4f006e5`. The wrong message produced `0x8211a0c259e1f41795aa55993a07a526e9a787d0b7bb3242a7b27553648a2ec2`. A local call to `MIPS64.sol.step` also reproduced the Cannon state hash at the sampled Keccak step. [Replay summary](./account-lab/cannon.json) · [Wallet migration and measured fees](./account-lab/README.md)


## leanSPHINCS with 18-byte hashes

Set `config.altSphincsV2Time` in execution genesis and `alt_sphincs_v2_time` in the rollup JSON to the same L2 timestamp. A compatible Kona prestate and matching SP1 program must be built for deployments that use those proof systems.

The new verifier uses address `0x0000000000000000000000000000000000010003`.
Input is exactly `public_key[36] || message[36] || signature[5646]`.
A successful verification returns an ABI word of one. Invalid inputs return zero.
The execution charge is 24,000 gas for this experimental template, including malformed inputs.
The schedule is disabled when unspecified. The original verifier at `0x010001` retains
its 32/32/7,740-byte interface and separate activation. Use a new key and signing
implementation for the 18-byte hash profile. The new encoding is incompatible with the old one.

The Go implementation follows [Geth #36137 at 69b0f1d1](https://github.com/ethereum/go-ethereum/tree/69b0f1d1b978c552c3a64a6609ad9ec75e36e00e/crypto/leansphincs).
The Rust verifier follows [the same upstream reference at 164608f](https://github.com/ethereum/lean-sphincs/blob/164608fbb6652e77625b1d024ab85a8c738d808e/evm/sphincs.py).
The gas and address are local template choices. Ethereum’s frame transaction ABI is separate.
