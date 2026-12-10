# OP account migration and fee comparison

The private Fjord execution devnet exercises the wallet and both wallet-callable precompiles. The source EOA transfers 0.02 test ETH into a new ERC-4337 account. Its leanSPHINCS key then authorizes a 0.001 test ETH payment through EntryPoint v0.8. The ECDSA smart-account control uses the same EntryPoint, relayer, gas parameters, amount and recipient. The recipient already holds 1 wei before the first payment. Account deployment and EntryPoint deposits are recorded separately.

## Reproduce

From the repository root, prepare the pinned superchain registry and build the node. This requires the Rust toolchain in `rust/rust-toolchain.toml`.

```sh
git submodule update --init superchain-registry
(cd rust && cargo build --locked --profile fast-build -p op-reth --no-default-features --features dev)
lab=$(mktemp -d)
python3 docs/altlayer/account-lab/genesis.py 0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266 > "$lab/genesis.json"
rust/target/fast-build/op-reth node --dev --chain "$lab/genesis.json" \
  --datadir "$lab/db" --log.file.directory "$lab/logs" \
  --addr 127.0.0.1 --port 0 --disable-discovery --max-inbound-peers 0 --max-outbound-peers 0 --nat none \
  --ipcdisable --http --http.addr 127.0.0.1 --http.port 18767 --http.api eth,net,web3,debug \
  --authrpc.addr 127.0.0.1 --authrpc.port 18768
```

The public dev address in this command is funded only in this isolated genesis. In a second terminal, from the repository root, run the known-answer transactions and the wallet integration test. The wallet test generates its own legacy and PQ keys. Its output contains the public transactions and receipts.

```sh
python3 docs/altlayer/account-lab/verify-gas.py 18767
(cd packages/lean-sphincs-account && npm ci && PQ_RPC_URL=http://127.0.0.1:18767 PQ_CHAIN_ID=901397 PQ_RESULTS=/tmp/op-pq-wallet.json npm run test:rpc)
```

Pass any successful test transaction hash to the read-only measurement tool while the node is running. It inspects a block containing one L1 attributes deposit and one user transaction. It feeds the entire block to the repository's span channel encoder, closes the channel, and counts the resulting Brotli-10 frame plus the derivation version byte.

```sh
tx=$(jq -r '.records[] | select(.kind == "pq-4337-payment") | .hash' /tmp/op-pq-wallet.json)
go run ./docs/altlayer/account-lab http://127.0.0.1:18767 "$tx"
```

## Sample measurements

| Payment of 0.001 test ETH | Receipt gas used | Signed transaction bytes | Bytes in single-block frame | Receipt L1 fee (wei) |
| --- | ---: | ---: | ---: | ---: |
| leanSPHINCS ERC-4337 | 230,800 | 8,567 | 8,114 | 610,142,349,014 |
| ECDSA ERC-4337 | 93,223 | 919 | 432 | 25,419,787,260 |
| ECDSA EOA | 21,000 | 118 | 194 | 8,831,469,778 |

In the two `handleOps` transactions, the nested `STATICCALL` used 13,200 gas for leanSPHINCS and 3,000 for ECDSA recovery. Separate direct known-answer transactions used 158,728 total gas for leanSPHINCS, 73,568 for leanXMSS and 25,676 for ECDSA recovery. The two PQ template calls both charge 13,200 gas internally. The larger signature adds intrinsic calldata gas.

The OP dev miner supplies fixed L1 fee inputs through its L1 attributes deposit. The receipt reports the modeled L1 fee charged by L2. Frame sizes assume one transaction in its own closed span channel. Production batch packing changes the overhead per transaction. This run covers local execution with self-submitted `handleOps`; public bundler acceptance, L1 publication and finalization are additional deployment checks.

The sample preserves the migration receipt hash, reverted direct call with the legacy key, seven rejected UserOperations, payment hashes and fee measurements. The original EOA can still control any assets held at its own address. The assurance tested here applies to funds received by the new account. [Recorded sample](./sample.json) · [Account implementation and SDK](../../../packages/lean-sphincs-account/README.md)

## Private-chain payment with the 18-byte hash profile

With `config.altSphincsV2Time = 0` in the local genesis, the SDK deployed
a new account, migrated 0.02 test ETH and paid 0.001 test ETH through EntryPoint
v0.8. The signer used the Go code from Geth PR #36137 at `69b0f1d1`.
An altered signature was rejected. The trace measured 24,000 gas inside
`0x010003`; the outer receipt used 232,672 gas. [Local sample](./lean-sphincs-v2-sample.json)
