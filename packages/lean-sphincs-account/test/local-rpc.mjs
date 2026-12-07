import assert from 'node:assert/strict';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import {
  Contract,
  ContractFactory,
  Interface,
  JsonRpcProvider,
  Wallet,
  Transaction,
  getBytes,
  getAddress,
  parseEther,
  toBeHex,
} from 'ethers';
import {
  checkAccount,
  createKey,
  deployAccount,
  entryPointAbi,
  migrateNative,
  nextNonce,
  operationHash,
  prepareCall,
  signOperation,
  submitOperation,
} from '../dist/sdk.js';

const url = new URL(process.env.PQ_RPC_URL ?? 'http://127.0.0.1:18765');
if (!['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname))
  throw new Error('The funded test harness requires loopback RPC');
const provider = new JsonRpcProvider(url.href, undefined, { cacheTimeout: -1 });
provider.pollingInterval = 200;
const chainId = (await provider.getNetwork()).chainId;
assert.equal(
  chainId,
  BigInt(process.env.PQ_CHAIN_ID ?? '901397'),
  'Unexpected private chain ID'
);
async function localFunder() {
  if (process.env.PQ_FUNDER_KEY_FILE) {
    return new Wallet(
      readFileSync(process.env.PQ_FUNDER_KEY_FILE, 'utf8').trim(),
      provider
    );
  }
  // The op-reth dev RPC signer can transfer value but rejects creation
  // requests. Sign deployments locally with a fresh, funded test wallet.
  const wallet = Wallet.createRandom().connect(provider);
  const faucet = await provider.getSigner(0);
  const funding = await faucet.sendTransaction({
    to: wallet.address,
    value: parseEther('0.4'),
    gasLimit: 21000n,
  });
  const receipt = await funding.wait();
  assert.equal(receipt?.status, 1, 'Local faucet transfer failed');
  return wallet;
}
const funder = await localFunder();
const legacy = Wallet.createRandom().connect(provider);
const relayer = Wallet.createRandom().connect(provider);
const recipient = Wallet.createRandom().address;
const amount = parseEther('0.001');
const records = [],
  rejected = [];
const output = process.env.PQ_RESULTS ?? 'results/local-rpc.json';
mkdirSync('results', { recursive: true });
async function record(kind, receipt, extra = {}) {
  const tx = await provider.send('eth_getTransactionByHash', [receipt.hash]);
  const r = await provider.send('eth_getTransactionReceipt', [receipt.hash]);
  let raw;
  try {
    raw = await provider.send('eth_getRawTransactionByHash', [receipt.hash]);
  } catch {}
  if (!raw)
    raw = Transaction.from(
      await provider.getTransaction(receipt.hash)
    ).serialized;
  const row = {
    kind,
    hash: receipt.hash,
    from: tx.from,
    to: tx.to,
    status: receipt.status,
    blockNumber: receipt.blockNumber,
    gasUsed: receipt.gasUsed.toString(),
    signedTxBytes: getBytes(raw).length,
    calldataBytes: getBytes(tx.input).length,
    l1Fee: r.l1Fee ?? null,
    l1GasUsed: r.l1GasUsed ?? null,
    l1GasPrice: r.l1GasPrice ?? null,
    gasPrice: r.effectiveGasPrice,
    rawSigned: raw,
    ...extra,
  };
  records.push(row);
  console.log(
    kind,
    receipt.hash,
    'gas',
    row.gasUsed,
    'signed bytes',
    row.signedTxBytes
  );
}
async function send(signer, to, value, kind) {
  const tx = await signer.sendTransaction({ to, value });
  await record(kind, await tx.wait());
}
const require = createRequire(import.meta.url);
const entryPointArtifact = require('@account-abstraction/contracts/artifacts/EntryPoint.json');
const controlArtifact = JSON.parse(
  readFileSync('artifacts/EcdsaControl.json', 'utf8')
);
const accountArtifact = JSON.parse(
  readFileSync('artifacts/LeanSphincsAccount.json', 'utf8')
);
await send(funder, legacy.address, parseEther('0.12'), 'fund-legacy');
await send(funder, relayer.address, parseEther('0.12'), 'fund-relayer');
// Give the recipient a positive balance before any compared payment (EVM new-account gas).
await send(funder, recipient, 1n, 'prefund-common-recipient');
const ep = await new ContractFactory(
  entryPointArtifact.abi,
  entryPointArtifact.bytecode,
  funder
).deploy();
await record('deploy-entrypoint', await ep.deploymentTransaction().wait());
const epAddress = await ep.getAddress();
const key = await createKey();
const pq = await deployAccount(funder, key, epAddress);
await record('deploy-pq-account', pq.deploymentReceipt);
const control = await new ContractFactory(
  controlArtifact.abi,
  controlArtifact.bytecode,
  funder
).deploy(legacy.address, epAddress);
await record(
  'deploy-ecdsa-control',
  await control.deploymentTransaction().wait()
);
const controlAddress = await control.getAddress();
await assert.rejects(checkAccount(provider, pq), /Untrusted EntryPoint/);
await assert.rejects(
  checkAccount(provider, { ...pq, chainId: chainId + 1n }, epAddress),
  /Unexpected account chain ID/
);
await assert.rejects(
  checkAccount(provider, { ...pq, publicKey: toBeHex(1n, 32) }, epAddress),
  /Unexpected account runtime/
);
await record(
  'migrate-native',
  await migrateNative(legacy, pq, key, parseEther('0.02'), epAddress)
);
await send(funder, controlAddress, parseEther('0.02'), 'fund-ecdsa-control');
for (const [kind, addr] of [
  ['pq', pq.address],
  ['ecdsa', controlAddress],
]) {
  await record(
    'entrypoint-deposit-' + kind,
    await (await ep.depositTo(addr, { value: parseEther('0.02') })).wait()
  );
}
const fd = await provider.getFeeData();
const fees = {
  verificationGasLimit: 200000n,
  callGasLimit: 100000n,
  preVerificationGas: 180000n,
  maxPriorityFeePerGas: fd.maxPriorityFeePerGas ?? 1000000000n,
  maxFeePerGas: fd.maxFeePerGas ?? fd.gasPrice ?? 1000000000n,
};
async function request(addr) {
  return prepareCall(
    addr,
    await nextNonce(provider, addr, epAddress),
    recipient,
    amount,
    '0x',
    fees
  );
}
const pqOp = await request(pq.address);
const signed = await signOperation(pqOp, chainId, epAddress, key);
assert.equal(
  operationHash(pqOp, chainId, epAddress),
  await ep.getUserOpHash(pqOp)
);
const epAtRelayer = new Contract(epAddress, entryPointAbi, relayer);
const pqAtOld = new Contract(pq.address, accountArtifact.abi, legacy);
const aaiface = new Interface(entryPointAbi);

async function mustReject(label, op, expectedReason) {
  try {
    await epAtRelayer.handleOps.staticCall([op], relayer.address);
  } catch (e) {
    const data = e.data ?? e.info?.error?.data;
    const parsed =
      typeof data === 'string' ? aaiface.parseError(data) : undefined;
    assert.equal(
      parsed?.name,
      'FailedOp',
      label + ' must fail in EntryPoint validation'
    );
    assert.match(parsed.args.reason, expectedReason, label);
    rejected.push({ label, reason: parsed.args.reason });
    return;
  }
  assert.fail(label + ' was accepted');
}
let before = await provider.getBalance(pq.address);
const oldBalance = await provider.getBalance(recipient);
// The former EOA signs a real, mined CALL to the new account. It has no execute authority.
await assert.rejects(
  pqAtOld.execute.staticCall(recipient, amount, '0x'),
  /account: not from EntryPoint/
);
const direct = await legacy.sendTransaction({
  to: pq.address,
  data: pqAtOld.interface.encodeFunctionData('execute', [
    recipient,
    amount,
    '0x',
  ]),
  gasLimit: 120000,
});
let failed;
try {
  await direct.wait();
} catch (e) {
  failed = e.receipt;
}
assert.equal(failed?.status, 0);
await record('reject-legacy-direct', failed);
const oldSig = legacy.signingKey.sign(
  operationHash(pqOp, chainId, epAddress)
).serialized;
await mustReject('legacy-ecdsa-userop', { ...pqOp, signature: oldSig }, /AA24/);
const wrongKey = await createKey();
await mustReject(
  'different-pq-key',
  await signOperation(pqOp, chainId, epAddress, wrongKey),
  /AA24/
);
await mustReject(
  'different-chain',
  await signOperation(pqOp, chainId + 1n, epAddress, key),
  /AA24/
);
await mustReject(
  'different-entrypoint',
  await signOperation(pqOp, chainId, recipient, key),
  /AA24/
);
await mustReject(
  'different-account',
  {
    ...signed,
    signature: (
      await signOperation(
        { ...pqOp, sender: controlAddress },
        chainId,
        epAddress,
        key
      )
    ).signature,
  },
  /AA24/
);
await mustReject(
  'changed-payment',
  {
    ...signed,
    callData: prepareCall(
      pq.address,
      pqOp.nonce,
      recipient,
      amount + 1n,
      '0x',
      fees
    ).callData,
  },
  /AA24/
);
assert.equal(await provider.getBalance(pq.address), before);
assert.equal(await provider.getBalance(recipient), oldBalance);
assert.equal(await nextNonce(provider, pq.address, epAddress), 0n);
async function payment(kind, op) {
  const bal = await provider.getBalance(recipient);
  const result = await submitOperation(relayer, op, epAddress);
  await record(kind, result.receipt, {
    userOpHash: result.userOpHash,
    userOpActualGasUsed: result.actualGasUsed.toString(),
    userOpActualGasCost: result.actualGasCost.toString(),
    userSignatureBytes: getBytes(op.signature).length,
    recipient,
    value: amount.toString(),
  });
  assert.equal(await provider.getBalance(recipient), bal + amount);
}
await payment('pq-4337-payment', signed);
assert.equal(await provider.getBalance(pq.address), before - amount);
assert.equal(await nextNonce(provider, pq.address, epAddress), 1n);
await mustReject('replay-consumed-nonce', signed, /AA25/);
const ecdsaOp = await request(controlAddress);
await payment('ecdsa-4337-payment', {
  ...ecdsaOp,
  signature: legacy.signingKey.sign(operationHash(ecdsaOp, chainId, epAddress))
    .serialized,
});
before = await provider.getBalance(recipient);
await send(legacy, recipient, amount, 'ecdsa-eoa-payment');
assert.equal(await provider.getBalance(recipient), before + amount);
const result = {
  chainId: chainId.toString(),
  entryPoint: epAddress,
  account: pq.address,
  control: controlAddress,
  legacy: legacy.address,
  relayer: relayer.address,
  recipient,
  amount: amount.toString(),
  negativeCases: rejected,
  records,
};
writeFileSync(output, JSON.stringify(result, null, 2) + '\n');
console.log(
  'PASS',
  output,
  'migrated and paid through ERC-4337 v0.8;',
  rejected.length,
  'negative UserOperations'
);
await provider.destroy();
