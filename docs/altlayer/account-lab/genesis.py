"""Print the private Fjord execution-devnet genesis for the account demo."""
import argparse
import gzip
import json
import re
from pathlib import Path

repo = Path(__file__).resolve().parents[3]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("funder", help="Fresh public EVM address to receive test ETH")
args = parser.parse_args()
if re.fullmatch(r"0x[0-9a-fA-F]{40}", args.funder) is None:
    parser.error("supply one 20-byte public address")

# Use the repository's real L1Block and GasPriceOracle predeploys so user
# transactions are charged for data at the dev miner's fixed L1 fee inputs.
fixtures = repo / "op-deployer/pkg/deployer/integration_test"
genesis = json.loads((fixtures / "cli/testdata/oracle/chain-901/genesis.json").read_text())
with gzip.open(fixtures / "testdata/allocs-l2-v160-11155111.json.gz", "rt") as f:
    genesis["alloc"] = json.load(f)
funded = args.funder[2:].lower()
if funded in genesis["alloc"] or int(funded, 16) < 0x10000:
    parser.error("supply a fresh address outside the predeploy and precompile sets")
genesis["alloc"][funded] = {"balance": hex(10 * 10**18)}
config = genesis["config"]
config.update(chainId=901397, altPqTime=0, altXmssTime=0, deltaTime=0)
# The op-reth dev miner's L1 attributes use the Ecotone encoding.
for later in ("graniteTime", "holoceneTime", "isthmusTime", "pragueTime"):
    config.pop(later, None)
genesis.update(timestamp=hex(1790000000), extraData="0x", gasLimit=hex(30_000_000))
print(json.dumps(genesis, separators=(",", ":")))
