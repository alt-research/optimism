import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { getBytes } from 'ethers';
import {
  createKey,
  operationHash,
  prepareCall,
  signOperation,
} from '../dist/sdk.js';
const { sphincsVerify } = createRequire(import.meta.url)('@kevaundray/lean-pq');

const account = '0x000000000000000000000000000000000000aaaa';
const other = '0x000000000000000000000000000000000000bbbb';
const ep = '0x000000000000000000000000000000000000eeee';
const fees = {
  verificationGasLimit: 140000n,
  callGasLimit: 90000n,
  preVerificationGas: 160000n,
  maxFeePerGas: 2n,
  maxPriorityFeePerGas: 1n,
};
test('signs the v0.8 domain, account, nonce, action and fee terms with an ephemeral PQ key', async () => {
  const key = await createKey();
  const op = prepareCall(account, 0n, other, 23n, '0x', fees);
  const signed = await signOperation(op, 901397n, ep, key);
  assert.equal(getBytes(signed.signature).length, 7740);
  const verify = (op, chainId, entryPoint) =>
    sphincsVerify(
      key.publicKey,
      Buffer.from(getBytes(operationHash(op, chainId, entryPoint))),
      Buffer.from(getBytes(signed.signature))
    );
  assert.doesNotThrow(() => verify(op, 901397n, ep));
  for (const [changed, chain, endpoint] of [
    [op, 901398n, ep],
    [op, 901397n, other],
    [{ ...op, sender: other }, 901397n, ep],
    [{ ...op, nonce: 1n }, 901397n, ep],
    [prepareCall(account, 0n, account, 23n, '0x', fees), 901397n, ep],
    [prepareCall(account, 0n, other, 24n, '0x', fees), 901397n, ep],
    [prepareCall(account, 0n, other, 23n, '0x01', fees), 901397n, ep],
    [{ ...op, preVerificationGas: 160001n }, 901397n, ep],
  ])
    assert.throws(() => verify(changed, chain, endpoint));
});
