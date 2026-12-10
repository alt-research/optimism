# leanSPHINCS account kit

This Node.js TypeScript SDK transfers native ETH from a legacy EOA into a new,
immutable smart account. Its spending authority is one leanSPHINCS public key.
A relayer submits signed user operations through the official ERC-4337 v0.8
EntryPoint. The relayer pays for the outer transaction and the account's
EntryPoint deposit or native balance covers the signed operation's gas terms.

## Requirements

Use a chain on which the AltLayer native leanSPHINCS verifier is active at
`0x0000000000000000000000000000000000010001`. The verifier accepts exactly
`publicKey[32] || messageDigest[32] || signature[7740]` and returns a 32-byte
0/1 word. The SDK signs with the upstream [leanVM Node binding 0.19.2](https://github.com/leanEthereum/leanVM/tree/17cb5cc6bb9af2321cfff3a50ccbeaf612e0113b/bindings/node).
The on-chain account inherits [BaseAccount from account-abstraction v0.8.0](https://github.com/eth-infinitism/account-abstraction/tree/v0.8.0/contracts).
It accepts ETH and supports the standard EntryPoint-authorized execute and executeBatch.

Obtain the trusted EntryPoint address from your chain configuration. The SDK defaults
to the canonical v0.8 deployment. For local tests the runner deploys the official
pinned EntryPoint bytecode and supplies that specific address explicitly. This
contract is an authorization dependency: a substituted or upgradeable EntryPoint
could invoke execution directly. Keep the trusted address independent of the
untrusted account descriptor.

## Use

Run `npm ci` and `npm run build` inside this directory. The build produces
`dist/sdk.js`, TypeScript declarations, and the account deployment artifacts.
The example assumes connected ethers v6 signers, a trusted EntryPoint, and gas
parameters obtained for the target chain.

```ts
import {
  createKey, deployAccount, migrateNative, nextNonce, prepareCall,
  signOperation, submitOperation,
} from './dist/sdk.js';

const { chainId } = await provider.getNetwork();
const key = await createKey(seedFromUserControlledStorage);
const account = await deployAccount(deployer, key, trustedEntryPoint);
await migrateNative(legacySigner, account, key, amountToMigrate, trustedEntryPoint);

const nonce = await nextNonce(provider, account.address, trustedEntryPoint);
const unsigned = prepareCall(account.address, nonce, recipient, paymentAmount, '0x', fees);
const signed = await signOperation(unsigned, chainId, trustedEntryPoint, key);
const { receipt, userOpHash } = await submitOperation(relayer, signed, trustedEntryPoint);
```

`createKey` accepts a 32-byte seed or generates a new ephemeral key. Applications
must provide their own user-controlled backup before migrating valuable assets.
The demo generates temporary keys locally. A migration transfers only the selected
native ETH amount into a new contract address. The source EOA retains its original
address, existing approvals and any unmoved assets. EIP-7702 address preservation,
key rotation and account recovery are outside this kit.

Before sending funds, `migrateNative` checks the chain ID, supplied PQ key,
independently trusted EntryPoint and exact deployed account bytecode, including
every immutable embedded in the runtime. It probes the native verifier with a
fresh locally signed challenge and a modified message. The SDK computes the ERC-4337
EIP-712 digest locally and checks it against the EntryPoint before submitting.
The digest covers the chain, EntryPoint, account, nonce, recipient, value,
calldata, gas limits and fee terms. EntryPoint consumes the nonce and the SDK
requires a successful UserOperationEvent from that EntryPoint.

## Tests and comparison

`npm test` compiles the TypeScript SDK and Solidity contracts. It also generates a
real ephemeral leanSPHINCS key and checks signature binding and tampering.

For the RPC test, start a local OP execution node with the verifier active and an
ephemeral funded test signer. Point the runner at a loopback URL. A local unlocked
RPC signer at index zero also works in place of the file. The script deploys a
fresh v0.8 EntryPoint and allocates test funds to fresh legacy, relayer and smart
accounts. Use disposable chains and test ETH.

```sh
PQ_RPC_URL=http://127.0.0.1:18765 PQ_CHAIN_ID=901397 \
PQ_FUNDER_KEY_FILE=/path/to/disposable-test-funder.key \
PQ_RESULTS=/tmp/pq-account-results.json npm run test:rpc
```

The RPC suite migrates 0.02 test ETH and pays 0.001 test ETH to a common,
already-funded recipient. It compares the PQ account, an ECDSA account using the
same v0.8 EntryPoint, and an EOA transfer. The two user operations use the same gas
parameters and relayer, with separate prefunded EntryPoint deposits. Setup,
migration and deployment costs are recorded separately. The harness checks the
recipient's balance increase, the sender account's native balance decrease, and
nonce consumption. It records the original EOA's reverted direct execution and
validation rejections for an old ECDSA signature, another PQ key, changed chain,
EntryPoint, account or amount, and replay of a consumed operation.

The output JSON contains raw signed **public transactions**, transaction hashes,
encoded sizes, receipt gas/DA fields and EntryPoint charges. Treat these as
measurements for the chosen local chain and gas schedule. This harness submits
`handleOps` directly. An external bundler must separately support the large
signature and the custom verifier in its validation policy. This is a development
prototype; the new account and SDK have not been independently audited.

## Accounts using the 18-byte hash profile

On a chain with `0x010003` enabled, pass a `LeanSphincsV2Signer` into the
existing deployment, migration and UserOperation functions. The signer exposes
`profile: 'n18'`, a 36-byte public key and a `sign(message)` function that
returns a 5,646-byte signature. Use a signer built for Geth #36137 at
`69b0f1d1`. The SDK supplies `0x414c5032 || userOpHash` as the 36-byte message.
The four-byte prefix is specific to these template accounts.

The legacy Node binding and `createKey()` still produce the first account
profile. The SDK accepts an external signer for the newer profile. Existing
legacy accounts retain their bytecode and signing rules.
