"""Submit three public known-answer vectors to a loopback OP execution devnet."""
import json
import sys
import time
import urllib.request
from pathlib import Path

account = "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266"  # op-reth --dev
url = "http://127.0.0.1:" + str(int(sys.argv[1]))
fixtures = Path(__file__).resolve().parents[3] / "rust/op-revm/tests/fixtures"
# Ethereum go-ethereum core/vm/testdata/precompiles/ecRecover.json, ValidKey.
ec = ("18c547e4f7b0f325ad1e56f57e26c745b09a3e503d86e00e5255ff7f715d3d1c"
      "000000000000000000000000000000000000000000000000000000000000001c"
      "73b1693892219d736caba55bdb67216e485557ea6b6af75f37096c9aa6a5a75f"
      "eeb940b1d03b21e36b0e47e79769f095fe2ab855bd91e3a38756b7d75a9c4549")


def rpc(method, params):
    payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
    req = urllib.request.Request(url, payload.encode(), {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as response:
        body = json.load(response)
    if "error" in body:
        raise RuntimeError(f"{method}: {body['error']}")
    return body["result"]


if int(rpc("eth_chainId", []), 16) != 901397:
    raise RuntimeError("expected the private account lab")
if not int(rpc("eth_getBalance", [account, "latest"]), 16):
    raise RuntimeError("generate the fee-lab genesis with the public dev account as funder")
known = [("ecrecover", 1, ec, "a94f5374fce5edbc8e2a8697c15331677e6ebf0b")]
for name, addr in [("leansphincs", 0x10001), ("leanxmss", 0x10002)]:
    data = (fixtures / name / "known-answer.bin").read_bytes()
    known.append((name, addr, data.hex(), "1"))
for name, addr, data, expected in known:
    tx = {"from": account, "to": f"0x{addr:040x}", "data": "0x" + data, "gas": hex(750000)}
    if rpc("eth_call", [tx, "latest"]) != "0x" + expected.zfill(64):
        raise RuntimeError(f"{name}: known-answer check failed")
    tx_hash = rpc("eth_sendTransaction", [tx])
    for _ in range(120):
        receipt = rpc("eth_getTransactionReceipt", [tx_hash])
        if receipt is not None:
            break
        time.sleep(0.5)
    if not receipt or int(receipt["status"], 16) != 1:
        raise RuntimeError(f"{name}: transaction did not succeed: {tx_hash}")
    print(name, tx_hash, flush=True)
