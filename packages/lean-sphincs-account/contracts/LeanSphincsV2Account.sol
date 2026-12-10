// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import {BaseAccount} from "@account-abstraction/contracts/core/BaseAccount.sol";
import {PackedUserOperation} from "@account-abstraction/contracts/interfaces/PackedUserOperation.sol";
import {IEntryPoint} from "@account-abstraction/contracts/interfaces/IEntryPoint.sol";

/// @notice ERC-4337 v0.8 account for chains with the AltLayer leanSPHINCS verifier.
/// @dev The immutable EntryPoint mediates every execute/executeBatch call, and the
/// account has no legacy owner, upgrade, recovery, or delegation authority.
contract LeanSphincsV2Account is BaseAccount {
    address internal constant VERIFIER = address(0x010003);
    uint256 internal constant SIGNATURE_LENGTH = 5646;

    bytes32 public immutable publicKeyHead;
    bytes4 public immutable publicKeyTail;
    IEntryPoint private immutable trustedEntryPoint;

    error InvalidConfiguration();

    constructor(bytes32 head, bytes4 tail, IEntryPoint entryPoint_) {
        if ((head == bytes32(0) && tail == bytes4(0)) || address(entryPoint_).code.length == 0) revert InvalidConfiguration();
        publicKeyHead = head;
        publicKeyTail = tail;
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
        (bool ok, bytes memory result) = VERIFIER.staticcall(abi.encodePacked(publicKeyHead, publicKeyTail, bytes4(0x414c5032), userOpHash, op.signature));
        return ok && result.length == 32 && abi.decode(result, (uint256)) == 1 ? 0 : 1;
    }
}
