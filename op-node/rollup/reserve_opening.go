package rollup

import (
	"errors"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
)

const (
	SepoliaOpenLedgerL1ChainID = uint64(11155111)
	SepoliaOpenLedgerL2ChainID = uint64(33979006)
	SepoliaOpenLedgerAmountWei = "999902000000000000000000"
)

var (
	SepoliaOpenLedgerGenesis  = common.HexToHash("0xd70505d35934dd5bc1387ecd9d4d5986d394d3b392f2ebfa75ebd99368495012")
	SepoliaOpenLedgerReserve  = common.HexToAddress("0x4200000000000000000000000000000000000029")
	SepoliaOpenLedgerSafe     = common.HexToAddress("0xB7161EFe2Ee2e45e50F9dD4Fb26a63ea3636C8F3")
	SepoliaOpenLedgerRecorder = common.HexToAddress("0x0Eab8eA52980164ed7b1820De022eA79DC107ecC")
)

// ReserveOpening binds the governance-approved, fixed-supply, one-time L2 reserve opening
// for the dedicated OpenLedger Sepolia rehearsal chain (33979006). Stock configurations
// leave this field nil.
type ReserveOpening struct {
	L1             uint64         `json:"l1"`
	L2             uint64         `json:"l2"`
	Genesis        common.Hash    `json:"genesis"`
	ActivationTime uint64         `json:"activationTime"`
	Reserve        common.Address `json:"reserve"`
	Amount         string         `json:"amount"`
	Approval       common.Hash    `json:"approval"`
	ApprovalNumber uint64         `json:"approvalNumber"`
	Safe           common.Address `json:"safe"`
	Recorder       common.Address `json:"recorder"`
	SafeHash       common.Hash    `json:"safeHash"`
}

// Check validates that a configured ReserveOpening matches the scoped Sepolia 33979006
// rehearsal guardrails and has well-formed activation and L1 authorization bindings.
func (o *ReserveOpening) Check(cfg *Config) error {
	if o == nil {
		return nil
	}
	if cfg == nil || cfg.L1ChainID == nil || cfg.L2ChainID == nil {
		return errors.New("reserve opening: missing rollup chain IDs")
	}
	if cfg.L1ChainID.Uint64() != SepoliaOpenLedgerL1ChainID ||
		cfg.L2ChainID.Uint64() != SepoliaOpenLedgerL2ChainID ||
		o.L1 != SepoliaOpenLedgerL1ChainID ||
		o.L2 != SepoliaOpenLedgerL2ChainID ||
		cfg.Genesis.L2.Hash != SepoliaOpenLedgerGenesis ||
		o.Genesis != SepoliaOpenLedgerGenesis ||
		cfg.BlockTime != 2 {
		return errors.New("reserve opening: wrong chain or genesis")
	}
	if o.ActivationTime <= cfg.Genesis.L2Time || (o.ActivationTime-cfg.Genesis.L2Time)%cfg.BlockTime != 0 {
		return errors.New("reserve opening: invalid activation timestamp")
	}
	if o.Reserve != SepoliaOpenLedgerReserve || o.Amount != SepoliaOpenLedgerAmountWei {
		return errors.New("reserve opening: wrong destination or amount")
	}
	if amt, ok := new(big.Int).SetString(o.Amount, 10); !ok || amt.Sign() <= 0 {
		return errors.New("reserve opening: invalid amount")
	}
	if o.Safe != SepoliaOpenLedgerSafe || o.Recorder != SepoliaOpenLedgerRecorder {
		return errors.New("reserve opening: wrong safe or recorder")
	}
	if o.Approval == (common.Hash{}) || o.ApprovalNumber <= cfg.Genesis.L1.Number || o.SafeHash == (common.Hash{}) {
		return errors.New("reserve opening: missing L1 approval reference")
	}
	return nil
}
