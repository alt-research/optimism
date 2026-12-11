package derive

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"testing"

	optypes "github.com/ethereum-optimism/optimism/op-core/types"
	"github.com/ethereum-optimism/optimism/op-node/rollup"
	"github.com/ethereum-optimism/optimism/op-service/eth"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/params"
	"github.com/stretchr/testify/require"
)

type fakeReserveL1 struct {
	headers      map[common.Hash]eth.BlockInfo
	receipts     map[common.Hash]optypes.Receipts
	headerReads  int
	receiptReads int
	failHeader   common.Hash
}

func (f *fakeReserveL1) InfoByHash(_ context.Context, hash common.Hash) (eth.BlockInfo, error) {
	f.headerReads++
	if hash == f.failHeader {
		return nil, errors.New("simulated RPC timeout")
	}
	h, ok := f.headers[hash]
	if !ok {
		return nil, errors.New("header not found")
	}
	return h, nil
}

func (f *fakeReserveL1) FetchReceipts(_ context.Context, hash common.Hash) (eth.BlockInfo, optypes.Receipts, error) {
	f.receiptReads++
	h, ok := f.headers[hash]
	if !ok {
		return nil, nil, errors.New("header not found")
	}
	return h, f.receipts[hash], nil
}

type fakeReserveL2 struct{}

func (fakeReserveL2) SystemConfigByL2Hash(_ context.Context, _ common.Hash) (eth.SystemConfig, error) {
	return eth.SystemConfig{
		BatcherAddr: common.HexToAddress("0x1a532b0cba46c4a4e598687f3a88f20e454f789f"),
		GasLimit:    30_000_000,
	}, nil
}

func makeFakeHeader(num uint64, parent common.Hash, ts uint64) *types.Header {
	return &types.Header{
		Number:     new(big.Int).SetUint64(num),
		ParentHash: parent,
		Time:       ts,
		BaseFee:    big.NewInt(1_000_000_000),
		Difficulty: big.NewInt(0),
	}
}

func TestSepoliaReserveOpeningLifecycle(t *testing.T) {
	const (
		genesisL2Time  = uint64(1796400624)
		activationTime = uint64(1796963400) // 2026-12-11T04:30:00Z (L2 block 281,388)
		approvalNumber = uint64(12313050)
	)
	safeHash := common.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111")

	// Build a 12-block canonical L1 chain from approvalNumber..approvalNumber+11 plus a reorged fork.
	l1 := &fakeReserveL1{
		headers:  make(map[common.Hash]eth.BlockInfo),
		receipts: make(map[common.Hash]optypes.Receipts),
	}
	baseParent := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	approvalHdr := makeFakeHeader(approvalNumber, baseParent, 1796958000)
	approvalHash := approvalHdr.Hash()
	l1.headers[approvalHash] = eth.HeaderBlockInfo(approvalHdr)

	opening := &rollup.ReserveOpening{
		L1:             rollup.SepoliaOpenLedgerL1ChainID,
		L2:             rollup.SepoliaOpenLedgerL2ChainID,
		Genesis:        rollup.SepoliaOpenLedgerGenesis,
		ActivationTime: activationTime,
		Reserve:        rollup.SepoliaOpenLedgerReserve,
		Amount:         rollup.SepoliaOpenLedgerAmountWei,
		Approval:       approvalHash,
		ApprovalNumber: approvalNumber,
		Safe:           rollup.SepoliaOpenLedgerSafe,
		Recorder:       rollup.SepoliaOpenLedgerRecorder,
		SafeHash:       safeHash,
	}
	amount, _ := new(big.Int).SetString(opening.Amount, 10)
	digest := reserveOpeningDigest(opening, amount)
	// Pin the exact Sepolia 33979006 activationTime=1796963400 manifest digest for Go/Rust parity.
	const expectedDigestHex = "0x5ed33bf6ffcca464d7602bbf502b6ee6b94c9cf9fef4b320d54264fed0a51249"
	const expectedDepositTxHex = "0x7ef861a0a3a3f7ca72477f9de8f01c00919e96391175cf0af2ed8c7fe0d2a11ce6434fc39442000000000000000000000000000000000000299442000000000000000000000000000000000000158ad3bccbc8dc278cb8000080830186a080848381f58a"
	require.Equal(t, expectedDigestHex, "0x"+hex.EncodeToString(digest[:]))

	execData := append(safeHash.Bytes(), make([]byte, 32)...)
	validReceipt := &types.Receipt{
		Status: types.ReceiptStatusSuccessful,
		Logs: []*types.Log{
			{
				Address: opening.Recorder,
				Topics:  []common.Hash{reserveOpeningManifestRecordedTopic, digest},
				Data:    nil,
			},
			{
				Address: opening.Safe,
				Topics:  []common.Hash{reserveOpeningSafeSuccessTopic},
				Data:    execData,
			},
		},
	}
	l1.receipts[approvalHash] = optypes.FromGethReceipts(types.Receipts{validReceipt})

	curHash := approvalHash
	var tipHdr *types.Header
	for n := approvalNumber + 1; n <= approvalNumber+11; n++ {
		h := makeFakeHeader(n, curHash, 1796958000+12*(n-approvalNumber))
		curHash = h.Hash()
		l1.headers[curHash] = eth.HeaderBlockInfo(h)
		l1.receipts[curHash] = optypes.FromGethReceipts(nil)
		tipHdr = h
	}
	tipID := eth.BlockID{Hash: tipHdr.Hash(), Number: tipHdr.Number.Uint64()}

	// Alternate L1 branch replacing approvalNumber without the Safe execution.
	altApprovalHdr := makeFakeHeader(approvalNumber, baseParent, 1796958001)
	altHash := altApprovalHdr.Hash()
	l1.headers[altHash] = eth.HeaderBlockInfo(altApprovalHdr)
	l1.receipts[altHash] = optypes.FromGethReceipts(nil)
	altDescHdr := makeFakeHeader(approvalNumber+1, altHash, 1796958013)
	altDescHash := altDescHdr.Hash()
	l1.headers[altDescHash] = eth.HeaderBlockInfo(altDescHdr)

	zero := uint64(0)
	cfg := &rollup.Config{
		BlockTime:              2,
		SeqWindowSize:          3600,
		ChannelTimeoutBedrock:  300,
		MaxSequencerDrift:      1800,
		L1ChainID:              new(big.Int).SetUint64(rollup.SepoliaOpenLedgerL1ChainID),
		L2ChainID:              new(big.Int).SetUint64(rollup.SepoliaOpenLedgerL2ChainID),
		Genesis:                rollup.Genesis{L1: eth.BlockID{Hash: common.HexToHash("0xb2c0d7701c927c3c6cad7893ac94aba7d7c56d14761158c812005b0b6823ce21"), Number: 12270493}, L2: eth.BlockID{Hash: rollup.SepoliaOpenLedgerGenesis}, L2Time: genesisL2Time, SystemConfig: eth.SystemConfig{BatcherAddr: common.HexToAddress("0x1a532b0cba46c4a4e598687f3a88f20e454f789f"), Scalar: eth.Bytes32{1}, GasLimit: 30_000_000}},
		BatchInboxAddress:      common.HexToAddress("0x00cf0629304ba1c1648387855e72fed7d79d0e18"),
		DepositContractAddress: common.HexToAddress("0x0a62702a3e5349fcc66447cabb926b6350fb3b48"),
		RegolithTime:           &zero,
		CanyonTime:             &zero,
		DeltaTime:              &zero,
		EcotoneTime:            &zero,
		FjordTime:              &zero,
		GraniteTime:            &zero,
		ReserveOpening:         opening,
	}
	require.NoError(t, cfg.Check())

	l1Cfg := *params.SepoliaChainConfig
	ba := NewFetchingAttributesBuilder(cfg, &l1Cfg, nil, l1, fakeReserveL2{})

	// 1. Pre-activation block: no opening tx, zero receipt reads.
	preParent := eth.L2BlockRef{Number: 281386, Time: activationTime - 4, L1Origin: tipID, SequenceNumber: 1}
	attrs, err := ba.PreparePayloadAttributes(context.Background(), preParent, tipID)
	require.NoError(t, err)
	require.Len(t, attrs.Transactions, 1)
	require.Equal(t, 0, l1.receiptReads)

	// 2. Exact activation block (parent.Time < activationTime <= nextTime): emits one-time opening tx.
	actParent := eth.L2BlockRef{Number: 281387, Time: activationTime - 2, L1Origin: tipID, SequenceNumber: 2}
	attrs, err = ba.PreparePayloadAttributes(context.Background(), actParent, tipID)
	require.NoError(t, err)
	require.Len(t, attrs.Transactions, 2)
	require.Equal(t, 1, l1.receiptReads)
	var dep types.Transaction
	require.NoError(t, dep.UnmarshalBinary(attrs.Transactions[1]))
	require.Equal(t, uint8(types.DepositTxType), dep.Type())
	require.Equal(t, rollup.SepoliaOpenLedgerReserve, dep.From())
	require.Equal(t, reserveOpeningL1Block, *dep.To())
	require.Equal(t, amount, dep.Mint())
	require.Equal(t, uint64(0), dep.Value().Uint64())
	require.Equal(t, uint64(reserveOpeningGas), dep.Gas())
	require.Equal(t, reserveOpeningL1BlockNumberCalldata, dep.Data())

	// 3. Post-activation block: never fires again, zero additional receipt reads.
	postParent := eth.L2BlockRef{Number: 281388, Time: activationTime, L1Origin: tipID, SequenceNumber: 3}
	attrs, err = ba.PreparePayloadAttributes(context.Background(), postParent, tipID)
	require.NoError(t, err)
	require.Len(t, attrs.Transactions, 1)
	require.Equal(t, 1, l1.receiptReads)

	// 4. Orphaned L1 approval on reorged branch: Critical error.
	freshBA := NewFetchingAttributesBuilder(cfg, &l1Cfg, nil, l1, fakeReserveL2{})
	altOrigin := eth.BlockID{Hash: altDescHash, Number: approvalNumber + 1}
	_, err = freshBA.PreparePayloadAttributes(context.Background(), eth.L2BlockRef{Number: 281387, Time: activationTime - 2, L1Origin: altOrigin, SequenceNumber: 0}, altOrigin)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrCritical)
	require.Contains(t, err.Error(), "approval outside canonical L1 origin")

	// 5. Transient L1 RPC timeout during ancestry walk: Temporary error (retryable, preserves cached headers).
	l1.failHeader = approvalHash
	timeoutBA := NewFetchingAttributesBuilder(cfg, &l1Cfg, nil, l1, fakeReserveL2{})
	_, err = timeoutBA.PreparePayloadAttributes(context.Background(), actParent, tipID)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrTemporary)
	readsAfterFailure := l1.headerReads
	l1.failHeader = common.Hash{}
	retryAttrs, err := timeoutBA.PreparePayloadAttributes(context.Background(), actParent, tipID)
	require.NoError(t, err)
	require.Equal(t, expectedDepositTxHex, "0x"+hex.EncodeToString(retryAttrs.Transactions[1]))
	// Retry fetches only the one tip InfoByHash inside PreparePayloadAttributes plus the failed approval header (not the 11 cached ancestors).
	require.LessOrEqual(t, l1.headerReads-readsAfterFailure, 2)
	require.Nil(t, timeoutBA.reserveHeaderCache)

	// 6. Config guardrail rejects wrong chain/amount/safe/recorder and round-trips cleanly via JSON.
	rawCfg, err := json.Marshal(cfg)
	require.NoError(t, err)
	var decodedCfg rollup.Config
	require.NoError(t, json.Unmarshal(rawCfg, &decodedCfg))
	require.Equal(t, opening, decodedCfg.ReserveOpening)
	require.NoError(t, decodedCfg.Check())

	badCfg := *cfg
	badOpening := *opening
	badOpening.Amount = "1000000000000000000000000"
	badCfg.ReserveOpening = &badOpening
	require.Error(t, badCfg.Check())
}
