package derive

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"

	optypes "github.com/ethereum-optimism/optimism/op-core/types"
	"github.com/ethereum-optimism/optimism/op-node/rollup"
	"github.com/ethereum-optimism/optimism/op-service/eth"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
)

const reserveOpeningGas = 100_000

var (
	reserveOpeningL1Block               = common.HexToAddress("0x4200000000000000000000000000000000000015")
	reserveOpeningL1BlockNumberCalldata = []byte{0x83, 0x81, 0xf5, 0x8a}
	reserveOpeningSafeSuccessTopic      = crypto.Keccak256Hash([]byte("ExecutionSuccess(bytes32,uint256)"))
	reserveOpeningManifestRecordedTopic = crypto.Keccak256Hash([]byte("ManifestRecorded(bytes32)"))
)

func reserveOpeningDenied(reason string) error {
	return NewCriticalError(errors.New(reason))
}

func reserveOpeningDigest(opening *rollup.ReserveOpening, amount *big.Int) common.Hash {
	body := []byte("OPENLEDGER/SEPOLIA/RESERVE/V1\x00")
	body = binary.BigEndian.AppendUint64(body, opening.L1)
	body = binary.BigEndian.AppendUint64(body, opening.L2)
	body = append(body, opening.Genesis.Bytes()...)
	body = binary.BigEndian.AppendUint64(body, opening.ActivationTime)
	body = append(body, opening.Reserve.Bytes()...)
	body = append(body, amount.FillBytes(make([]byte, 32))...)
	return crypto.Keccak256Hash(body)
}

func (ba *FetchingAttributesBuilder) reserveOpeningUpgrade(ctx context.Context, parent eth.L2BlockRef, origin eth.BlockID, nextTime uint64) ([]byte, error) {
	opening := ba.rollupCfg.ReserveOpening
	if opening == nil {
		return nil, nil
	}
	if err := opening.Check(ba.rollupCfg); err != nil {
		return nil, NewCriticalError(err)
	}
	// Exact OP Stack one-time timestamp boundary: active on the single canonical block where
	// parent.Time < ActivationTime <= nextTime. Never fires before or after.
	if !(nextTime >= opening.ActivationTime && parent.Time < opening.ActivationTime) {
		return nil, nil
	}
	amount, ok := new(big.Int).SetString(opening.Amount, 10)
	if !ok {
		return nil, reserveOpeningDenied("reserve opening: invalid amount")
	}
	digest := reserveOpeningDigest(opening, amount)
	if err := ba.checkReserveOpeningReceipt(ctx, opening, origin, digest); err != nil {
		return nil, err
	}
	intent := UpgradeDepositSource{Intent: "OpenLedger Sepolia 33979006 fixed-supply reserve opening " + digest.Hex()}
	return (&optypes.DepositTx{
		SourceHash: intent.SourceHash(),
		From:       opening.Reserve,
		To:         &reserveOpeningL1Block,
		Mint:       amount,
		Value:      new(big.Int),
		Gas:        reserveOpeningGas,
		Data:       reserveOpeningL1BlockNumberCalldata,
	}).MarshalBinary()
}

func (ba *FetchingAttributesBuilder) checkReserveOpeningReceipt(ctx context.Context, opening *rollup.ReserveOpening, origin eth.BlockID, digest common.Hash) error {
	if origin.Number < opening.ApprovalNumber {
		return reserveOpeningDenied("reserve opening: approval after candidate origin")
	}
	if ba.verifiedReserveOrigins != nil {
		if _, ok := ba.verifiedReserveOrigins[origin.Hash]; ok {
			return nil
		}
	}
	fetchHeader := func(hash common.Hash) (eth.BlockInfo, error) {
		if ba.reserveHeaderCache != nil {
			if cached, ok := ba.reserveHeaderCache[hash]; ok {
				return cached, nil
			}
		}
		hdr, err := ba.l1.InfoByHash(ctx, hash)
		if err != nil {
			return nil, err
		}
		if hdr.Hash() != hash {
			return nil, reserveOpeningDenied("reserve opening: header hash mismatch")
		}
		if ba.reserveHeaderCache == nil {
			ba.reserveHeaderCache = make(map[common.Hash]eth.BlockInfo)
		}
		ba.reserveHeaderCache[hash] = hdr
		return hdr, nil
	}
	h, err := fetchHeader(origin.Hash)
	if err != nil {
		if errors.Is(err, ErrCritical) {
			return err
		}
		return NewTemporaryError(fmt.Errorf("reserve opening: fetch origin header %s: %w", origin.Hash, err))
	}
	if h.Hash() != origin.Hash || h.NumberU64() != origin.Number {
		return reserveOpeningDenied("reserve opening: origin header mismatch")
	}
	visited := make([]common.Hash, 0, origin.Number-opening.ApprovalNumber+1)
	visited = append(visited, h.Hash())
	for h.NumberU64() > opening.ApprovalNumber {
		key := h.ParentHash()
		if ba.verifiedReserveOrigins != nil {
			if _, ok := ba.verifiedReserveOrigins[key]; ok {
				for _, v := range visited {
					ba.verifiedReserveOrigins[v] = struct{}{}
				}
				ba.reserveHeaderCache = nil
				return nil
			}
		}
		ancestor, err := fetchHeader(key)
		if err != nil {
			if errors.Is(err, ErrCritical) {
				return err
			}
			return NewTemporaryError(fmt.Errorf("reserve opening: fetch L1 ancestor %s: %w", key, err))
		}
		if ancestor.Hash() != key || ancestor.NumberU64() != h.NumberU64()-1 {
			return reserveOpeningDenied("reserve opening: broken L1 ancestry")
		}
		h = ancestor
		visited = append(visited, h.Hash())
	}
	if h.Hash() != opening.Approval {
		return reserveOpeningDenied("reserve opening: approval outside canonical L1 origin")
	}
	info, receipts, err := ba.l1.FetchReceipts(ctx, h.Hash())
	if err != nil {
		return NewTemporaryError(fmt.Errorf("reserve opening: fetch approval receipts %s: %w", h.Hash(), err))
	}
	if info.Hash() != h.Hash() {
		return reserveOpeningDenied("reserve opening: wrong receipt block")
	}
	approvedCount := 0
	executionData := append(opening.SafeHash.Bytes(), make([]byte, 32)...)
	for _, receipt := range receipts.Geth() {
		if receipt.Status != 1 {
			continue
		}
		var safeMatches, recorderMatches int
		for _, log := range receipt.Logs {
			if log.Address == opening.Safe &&
				len(log.Topics) == 1 &&
				log.Topics[0] == reserveOpeningSafeSuccessTopic &&
				bytes.Equal(log.Data, executionData) {
				safeMatches++
			}
			if log.Address == opening.Recorder &&
				len(log.Topics) == 2 &&
				log.Topics[0] == reserveOpeningManifestRecordedTopic &&
				log.Topics[1] == digest &&
				len(log.Data) == 0 {
				recorderMatches++
			}
		}
		if safeMatches == 1 && recorderMatches == 1 {
			approvedCount++
		}
	}
	if approvedCount != 1 {
		return reserveOpeningDenied("reserve opening: expected one successful Safe and recorder receipt")
	}
	if ba.verifiedReserveOrigins == nil {
		ba.verifiedReserveOrigins = make(map[common.Hash]struct{}, len(visited))
	}
	for _, v := range visited {
		ba.verifiedReserveOrigins[v] = struct{}{}
	}
	ba.reserveHeaderCache = nil
	return nil
}
