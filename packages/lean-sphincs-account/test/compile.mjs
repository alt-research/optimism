import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import solc from 'solc';

const files = ['contracts/LeanSphincsAccount.sol', 'contracts/LeanSphincsV2Account.sol', 'test/EcdsaControl.sol'];
const sources = Object.fromEntries(
  files.map((x) => [x, { content: readFileSync(x, 'utf8') }])
);
const input = {
  language: 'Solidity',
  sources,
  settings: {
    optimizer: { enabled: true, runs: 200 },
    evmVersion: 'cancun',
    outputSelection: {
      '*': {
        '': ['ast'],
        '*': [
          'abi',
          'evm.bytecode.object',
          'evm.deployedBytecode.object',
          'evm.deployedBytecode.immutableReferences',
        ],
      },
    },
  },
};
const result = JSON.parse(
  solc.compile(JSON.stringify(input), {
    import: (path) => {
      try {
        return { contents: readFileSync(join('node_modules', path), 'utf8') };
      } catch {
        return { error: 'Import unavailable: ' + path };
      }
    },
  })
);
for (const e of result.errors ?? []) {
  if (e.severity === 'error') throw new Error(e.formattedMessage);
}
mkdirSync('artifacts', { recursive: true });
for (const source of files) {
  for (const [name, c] of Object.entries(result.contracts[source])) {
    const runtime = c.evm.deployedBytecode;
    const declarations = result.sources[source].ast.nodes.find(
      (n) => n.name === name
    ).nodes;
    const immutableReferences = Object.fromEntries(
      Object.entries(runtime.immutableReferences).map(([id, slots]) => [
        declarations.find((n) => n.id === Number(id)).name,
        slots,
      ])
    );
    writeFileSync(
      'artifacts/' + name + '.json',
      JSON.stringify({
        abi: c.abi,
        bytecode: '0x' + c.evm.bytecode.object,
        runtime: '0x' + runtime.object,
        immutableReferences,
      }) + '\n'
    );
  }
}
