// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import {BaseAccount} from "@account-abstraction/contracts/core/BaseAccount.sol";
import {PackedUserOperation} from "@account-abstraction/contracts/interfaces/PackedUserOperation.sol";
import {IEntryPoint} from "@account-abstraction/contracts/interfaces/IEntryPoint.sol";

/// @notice ERC-4337 v0.8 account for chains with the AltLayer leanSPHINCS verifier.
/// @dev The immutable EntryPoint mediates every execute/executeBatch call, and the
/// account has no legacy owner, upgrade, recovery, or delegation authority.
contract LeanSphincsAccount is BaseAccount {
    address internal constant VERIFIER = address(0x010001);
    uint256 internal constant SIGNATURE_LENGTH = 7740;

    bytes32 public immutable publicKey;
    IEntryPoint private immutable trustedEntryPoint;

    error InvalidConfiguration();

    constructor(bytes32 key, IEntryPoint entryPoint_) {
        if (key == bytes32(0) || address(entryPoint_).code.length == 0) revert InvalidConfiguration();
        publicKey = key;
        trustedEntryPoint = entryPoint_;
    }

    receive() external payable {}

    function entryPoint() public view override returns (IEntryPoint) {
        return trustedEntryPoint;
    }

    function _validateSignature(PackedUserOperation calldata op, bytes32 userOpHash)
        internal
        view
        override
        returns (uint256)
    {
        if (op.signature.length != SIGNATURE_LENGTH) return 1;
        (bool ok, bytes memory result) = VERIFIER.staticcall(abi.encodePacked(publicKey, userOpHash, op.signature));
        return ok && result.length == 32 && abi.decode(result, (uint256)) == 1 ? 0 : 1;
    }
}
