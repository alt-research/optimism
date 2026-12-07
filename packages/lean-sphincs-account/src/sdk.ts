import { readFileSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { createRequire } from 'node:module';
import {
  concat,
  Contract,
  ContractFactory,
  getAddress,
  getBytes,
  hexlify,
  id,
  keccak256,
  Interface,
  toBeHex,
  TypedDataEncoder,
  zeroPadValue,
  type BytesLike,
  type Provider,
  type Signer,
  type TransactionReceipt,
} from 'ethers';
import type { SphincsSecretKey } from '@kevaundray/lean-pq';

const require = createRequire(import.meta.url);
const lean: typeof import('@kevaundray/lean-pq') = require('@kevaundray/lean-pq');
const abi = new Interface([
  'function execute(address target, uint256 value, bytes data)',
]);

export const verifier = getAddress(
  '0x0000000000000000000000000000000000010001'
);
export const canonicalEntryPoint = getAddress(
  '0x4337084d9e255ff0702461cf8895ce9e3b5ff108'
);

export const entryPointAbi = [
  'function getNonce(address sender, uint192 key) view returns (uint256)',
  'function depositTo(address account) payable',
  'function balanceOf(address account) view returns (uint256)',
  'function getUserOpHash((address sender,uint256 nonce,bytes initCode,bytes callData,bytes32 accountGasLimits,uint256 preVerificationGas,bytes32 gasFees,bytes paymasterAndData,bytes signature) userOp) view returns (bytes32)',
  'function handleOps((address sender,uint256 nonce,bytes initCode,bytes callData,bytes32 accountGasLimits,uint256 preVerificationGas,bytes32 gasFees,bytes paymasterAndData,bytes signature)[] ops, address beneficiary)',
  'event UserOperationEvent(bytes32 indexed userOpHash,address indexed sender,address indexed paymaster,uint256 nonce,bool success,uint256 actualGasCost,uint256 actualGasUsed)',
  'error FailedOp(uint256 opIndex,string reason)',
] as const;

export interface PackedOp {
  sender: string;
  nonce: bigint;
  initCode: string;
  callData: string;
  accountGasLimits: string;
  preVerificationGas: bigint;
  gasFees: string;
  paymasterAndData: string;
  signature: string;
}
export interface Fees {
  verificationGasLimit: bigint;
  callGasLimit: bigint;
  preVerificationGas: bigint;
  maxPriorityFeePerGas: bigint;
  maxFeePerGas: bigint;
}
export interface AccountDetails {
  address: string;
  publicKey: string;
  entryPoint: string;
  chainId: bigint;
}

const fields = {
  PackedUserOperation: [
    { name: 'sender', type: 'address' },
    { name: 'nonce', type: 'uint256' },
    { name: 'initCode', type: 'bytes' },
    { name: 'callData', type: 'bytes' },
    { name: 'accountGasLimits', type: 'bytes32' },
    { name: 'preVerificationGas', type: 'uint256' },
    { name: 'gasFees', type: 'bytes32' },
    { name: 'paymasterAndData', type: 'bytes' },
  ],
};

function artifact() {
  return JSON.parse(
    readFileSync(
      new URL('../artifacts/LeanSphincsAccount.json', import.meta.url),
      'utf8'
    )
  );
}

export async function createKey(seed?: Uint8Array): Promise<SphincsSecretKey> {
  if (seed && seed.byteLength !== 32)
    throw new Error('The leanSPHINCS seed must be 32 bytes');
  if (!seed) return lean.SphincsSecretKey.generate();
  const copy = Buffer.from(seed);
  try {
    return await lean.SphincsSecretKey.fromSeed(copy);
  } finally {
    copy.fill(0);
  }
}

/** Only accepts plain, already-deployed accounts. Delegated EOAs require different initCode hashing. */
export function operationHash(
  op: PackedOp,
  chainId: bigint,
  entryPoint: string
): string {
  if (op.initCode !== '0x')
    throw new Error('This SDK signs operations for deployed accounts only');
  return TypedDataEncoder.hash(
    {
      name: 'ERC4337',
      version: '1',
      chainId,
      verifyingContract: getAddress(entryPoint),
    },
    fields,
    op
  );
}

function pair(high: bigint, low: bigint): string {
  return concat([toBeHex(high, 16), toBeHex(low, 16)]);
}
export function prepareCall(
  sender: string,
  nonce: bigint,
  target: string,
  value: bigint,
  data: BytesLike,
  fees: Fees
): PackedOp {
  if (fees.maxPriorityFeePerGas > fees.maxFeePerGas)
    throw new Error('Priority fee exceeds max fee');
  return {
    sender: getAddress(sender),
    nonce,
    initCode: '0x',
    callData: abi.encodeFunctionData('execute', [
      getAddress(target),
      value,
      data,
    ]),
    accountGasLimits: pair(fees.verificationGasLimit, fees.callGasLimit),
    preVerificationGas: fees.preVerificationGas,
    gasFees: pair(fees.maxPriorityFeePerGas, fees.maxFeePerGas),
    paymasterAndData: '0x',
    signature: '0x',
  };
}
export async function signOperation(
  op: PackedOp,
  chainId: bigint,
  entryPoint: string,
  key: SphincsSecretKey
): Promise<PackedOp> {
  const digest = Buffer.from(getBytes(operationHash(op, chainId, entryPoint)));
  return { ...op, signature: hexlify(await key.sign(digest)) };
}

/** Before moving value, prove this RPC's native helper recognizes both a good and a bad signature. */
export async function checkVerifier(
  provider: Provider,
  key: SphincsSecretKey
): Promise<void> {
  const digest = Buffer.from(
    getBytes(
      keccak256(
        concat([
          id('AltLayer leanSPHINCS capability check v1'),
          randomBytes(32),
        ])
      )
    )
  );
  const sig = await key.sign(digest);
  const other = Buffer.from(digest);
  other[0] ^= 1;
  for (const [message, valid] of [
    [digest, 1],
    [other, 0],
  ] as const) {
    const result = await provider.call({
      to: verifier,
      data: concat([key.publicKey, message, sig]),
    });
    if (result.toLowerCase() !== toBeHex(valid, 32))
      throw new Error('leanSPHINCS verifier capability check failed');
  }
}

function providerOf(signer: Signer): Provider {
  if (!signer.provider)
    throw new Error('Signer must be connected to a provider');
  return signer.provider;
}
export async function deployAccount(
  signer: Signer,
  key: SphincsSecretKey,
  entryPoint = canonicalEntryPoint
): Promise<AccountDetails & { deploymentReceipt: TransactionReceipt }> {
  const provider = providerOf(signer);
  await checkVerifier(provider, key);
  if ((await provider.getCode(entryPoint)) === '0x')
    throw new Error('Trusted EntryPoint is missing');
  const a = artifact();
  const contract = await new ContractFactory(a.abi, a.bytecode, signer).deploy(
    key.publicKey,
    entryPoint
  );
  const deploymentReceipt = await contract.deploymentTransaction()?.wait();
  if (!deploymentReceipt || deploymentReceipt.status !== 1)
    throw new Error('Account deployment failed');
  return {
    address: await contract.getAddress(),
    publicKey: hexlify(key.publicKey),
    entryPoint: getAddress(entryPoint),
    chainId: (await provider.getNetwork()).chainId,
    deploymentReceipt,
  };
}

/** Match every byte of the build artifact, including every use of each immutable. */
export async function checkAccount(
  provider: Provider,
  details: AccountDetails,
  trustedEntryPoint = canonicalEntryPoint
): Promise<void> {
  // trustedEntryPoint comes from the wallet's chain configuration, independently of the account descriptor.
  if (getAddress(details.entryPoint) !== getAddress(trustedEntryPoint))
    throw new Error('Untrusted EntryPoint');
  if (details.chainId !== (await provider.getNetwork()).chainId)
    throw new Error('Unexpected account chain ID');
  const a = artifact();
  const expected = getBytes(a.runtime);
  const values: Record<string, string> = {
    publicKey: details.publicKey,
    trustedEntryPoint: zeroPadValue(getAddress(trustedEntryPoint), 32),
  };
  for (const [name, slots] of Object.entries(a.immutableReferences) as [
    string,
    { start: number; length: number }[],
  ][]) {
    for (const { start, length } of slots) {
      const value = getBytes(values[name]);
      if (value.length !== length)
        throw new Error('Unexpected immutable length');
      expected.set(value, start);
    }
  }
  if (
    (await provider.getCode(details.address)).toLowerCase() !==
    hexlify(expected)
  ) {
    throw new Error('Unexpected account runtime, PQ key or EntryPoint');
  }
}
export async function migrateNative(
  legacySigner: Signer,
  account: AccountDetails,
  key: SphincsSecretKey,
  amount: bigint,
  trustedEntryPoint = canonicalEntryPoint
): Promise<TransactionReceipt> {
  if (
    amount <= 0n ||
    hexlify(key.publicKey).toLowerCase() !== account.publicKey.toLowerCase()
  )
    throw new Error('Invalid amount or PQ key');
  const provider = providerOf(legacySigner);
  await checkAccount(provider, account, trustedEntryPoint);
  await checkVerifier(provider, key);
  const receipt = await (
    await legacySigner.sendTransaction({ to: account.address, value: amount })
  ).wait();
  if (!receipt || receipt.status !== 1)
    throw new Error('Migration transfer failed');
  return receipt;
}

export async function nextNonce(
  provider: Provider,
  account: string,
  entryPoint = canonicalEntryPoint
): Promise<bigint> {
  return new Contract(entryPoint, entryPointAbi, provider).getNonce(account, 0);
}

/** Submit through EntryPoint.handleOps using a gas-paying relayer and verify the per-operation result. */
export async function submitOperation(
  relayer: Signer,
  op: PackedOp,
  entryPoint = canonicalEntryPoint
) {
  const provider = providerOf(relayer);
  const ep = new Contract(entryPoint, entryPointAbi, relayer);
  const { chainId } = await provider.getNetwork();
  const hash = operationHash(op, chainId, entryPoint);
  if ((await ep.getUserOpHash(op)).toLowerCase() !== hash.toLowerCase())
    throw new Error('EntryPoint hash mismatch');
  const receipt: TransactionReceipt | null = await (
    await ep.handleOps([op], await relayer.getAddress())
  ).wait();
  if (!receipt || receipt.status !== 1)
    throw new Error('handleOps transaction failed');
  for (const log of receipt.logs) {
    if (getAddress(log.address) !== getAddress(entryPoint)) continue;
    const event = ep.interface.parseLog({
      topics: [...log.topics],
      data: log.data,
    });
    if (
      event?.name === 'UserOperationEvent' &&
      event.args.userOpHash === hash
    ) {
      if (!event.args.success)
        throw new Error('UserOperation execution failed in ' + receipt.hash);
      return {
        receipt,
        userOpHash: hash,
        actualGasCost: BigInt(event.args.actualGasCost),
        actualGasUsed: BigInt(event.args.actualGasUsed),
      };
    }
  }
  throw new Error('No matching UserOperationEvent in ' + receipt.hash);
}
