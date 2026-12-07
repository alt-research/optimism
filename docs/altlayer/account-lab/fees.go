// This read-only command measures an isolated user transaction on the Fjord
// account lab. Run it from the repository root with go run.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"os"
	"time"

	"github.com/ethereum-optimism/optimism/op-node/rollup"
	"github.com/ethereum-optimism/optimism/op-node/rollup/derive"
	"github.com/ethereum-optimism/optimism/op-service/eth"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/rpc"
)

type rpcBlock struct {
	Hash         common.Hash
	ParentHash   common.Hash
	Timestamp    hexutil.Uint64
	Transactions []common.Hash
}

type receipt struct {
	BlockHash         common.Hash
	Status            hexutil.Uint64
	GasUsed           hexutil.Uint64
	EffectiveGasPrice *hexutil.Big
	L1Fee             *hexutil.Big
}

type reading struct {
	TxHash         common.Hash `json:"transaction"`
	BlockHash      common.Hash `json:"block"`
	GasUsed        uint64      `json:"gasUsed"`
	L2FeeWei       string      `json:"l2FeeWei"`
	L1FeeWei       string      `json:"l1FeeWei"`
	SignedTxBytes  int         `json:"signedTxBytes"`
	SpanFrameBytes int         `json:"spanFrameBytesIncludingVersion"`
}

func measure(ctx context.Context, client *rpc.Client, cfg *rollup.Config, hash common.Hash) (reading, error) {
	var r *receipt
	if err := client.CallContext(ctx, &r, "eth_getTransactionReceipt", hash); err != nil {
		return reading{}, err
	}
	if r == nil || r.Status != 1 || r.EffectiveGasPrice == nil || r.L1Fee == nil {
		return reading{}, fmt.Errorf("expected a successful OP receipt with fee data for %s", hash)
	}
	var block rpcBlock
	if err := client.CallContext(ctx, &block, "eth_getBlockByHash", r.BlockHash, false); err != nil {
		return reading{}, err
	}
	if len(block.Transactions) != 2 || block.Transactions[1] != hash {
		return reading{}, fmt.Errorf("expected exactly one L1 attributes transaction and one user transaction in %s", r.BlockHash)
	}
	payload := &eth.ExecutionPayload{ParentHash: block.ParentHash, Timestamp: block.Timestamp}
	for _, h := range block.Transactions {
		var raw hexutil.Bytes
		if err := client.CallContext(ctx, &raw, "eth_getRawTransactionByHash", h); err != nil {
			return reading{}, err
		}
		if len(raw) == 0 {
			return reading{}, fmt.Errorf("missing signed transaction %s", h)
		}
		payload.Transactions = append(payload.Transactions, raw)
	}
	channel, err := derive.NewSpanChannelOut(eth.MaxBlobDataSize-1, derive.Brotli10, rollup.NewChainSpec(cfg))
	if err != nil {
		return reading{}, err
	}
	if _, err := channel.AddBlock(cfg, payload); err != nil {
		return reading{}, err
	}
	if err := channel.Close(); err != nil {
		return reading{}, err
	}
	var frame bytes.Buffer
	if _, err := channel.OutputFrame(&frame, eth.MaxBlobDataSize-1); err != io.EOF {
		return reading{}, fmt.Errorf("expected one complete frame, got %v", err)
	}
	gas := uint64(r.GasUsed)
	l2Fee := new(big.Int).Mul(new(big.Int).SetUint64(gas), r.EffectiveGasPrice.ToInt())
	return reading{hash, block.Hash, gas, l2Fee.String(), r.L1Fee.ToInt().String(), len(payload.Transactions[1]), 1 + frame.Len()}, nil
}

func run() error {
	if len(os.Args) < 3 {
		return fmt.Errorf("usage: fees RPC_URL TX_HASH [TX_HASH ...]")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := rpc.DialContext(ctx, os.Args[1])
	if err != nil {
		return err
	}
	defer client.Close()
	var id hexutil.Big
	if err := client.CallContext(ctx, &id, "eth_chainId"); err != nil {
		return err
	}
	if id.ToInt().Cmp(big.NewInt(901397)) != 0 {
		return fmt.Errorf("expected the private Fjord lab chain 901397, got %s", id.ToInt())
	}
	var genesis rpcBlock
	if err := client.CallContext(ctx, &genesis, "eth_getBlockByNumber", "0x0", false); err != nil {
		return err
	}
	zero := uint64(0)
	cfg := &rollup.Config{
		Genesis: rollup.Genesis{L2Time: uint64(genesis.Timestamp)}, L2ChainID: id.ToInt(),
		BlockTime: 2, DeltaTime: &zero, EcotoneTime: &zero, FjordTime: &zero,
	}
	enc := json.NewEncoder(os.Stdout)
	for _, arg := range os.Args[2:] {
		var hash common.Hash
		if err := hash.UnmarshalText([]byte(arg)); err != nil {
			return err
		}
		row, err := measure(ctx, client, cfg, hash)
		if err != nil {
			return err
		}
		if err := enc.Encode(row); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
