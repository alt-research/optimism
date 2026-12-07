The 26 verification cases come from the upstream Geth leanSPHINCS candidate at
[937a8408](https://github.com/ethereum/go-ethereum/tree/937a84088dc0c7e6e630a47a65e1b0898107e25f/crypto/leansphincs/testdata/ethlib/verify).
Geth records [EthLib 03547dd8 as the source](https://github.com/ethereum/go-ethereum/blob/937a84088dc0c7e6e630a47a65e1b0898107e25f/crypto/leansphincs/testdata/ethlib/SOURCES).
In directory-name order, concatenate each YAML public key, message and signature (hex without `0x`) into `input`.
The Geth bool-returning API maps upstream `output: null` (malformed length) to false.
There are three true, nineteen false and four null cases. `known-answer.bin` is the raw wire input of `verify_valid_known_answer`.
