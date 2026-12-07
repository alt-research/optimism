// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import {BaseAccount} from "@account-abstraction/contracts/core/BaseAccount.sol";
import {IEntryPoint} from "@account-abstraction/contracts/interfaces/IEntryPoint.sol";
import {PackedUserOperation} from "@account-abstraction/contracts/interfaces/PackedUserOperation.sol";
import {ECDSA} from "@openzeppelin/contracts/utils/cryptography/ECDSA.sol";

/// @dev Benchmark control with the same EntryPoint, execution and prefund behavior.
contract EcdsaControl is BaseAccount {
    address public immutable owner;
    IEntryPoint private immutable ep;

    constructor(address signer, IEntryPoint entryPoint_) {
        owner = signer;
        ep = entryPoint_;
    }
    receive() external payable {}

    function entryPoint() public view override returns (IEntryPoint) {
        return ep;
    }

    function _validateSignature(PackedUserOperation calldata op, bytes32 hash)
        internal
        view
        override
        returns (uint256)
    {
        (address signer, ECDSA.RecoverError err,) = ECDSA.tryRecover(hash, op.signature);
        return err == ECDSA.RecoverError.NoError && signer == owner ? 0 : 1;
    }
}
