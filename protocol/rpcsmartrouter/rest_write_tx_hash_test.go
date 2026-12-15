package rpcsmartrouter

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/crypto/blake2b"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/keeper"
)

// Real transactions, each with the hash its chain's own software reported for it, read on 5 December
// 2026 (MAG-5257). None of the hashes is computed by the code under test:
//
//   - Stellar: Horizon's transactions list (horizon.stellar.org, horizon-testnet.stellar.org), which
//     gives each transaction's envelope_xdr beside the hash Horizon computed for it.
//   - Cosmos Hub: CometBFT's tx_search (cosmos-rpc.publicnode.com), which gives each transaction's
//     bytes beside the hash the node computed.
//   - Cardano: Koios's tx_cbor (api.koios.rest, preprod.koios.rest), the CBOR of a transaction whose
//     ID db-sync recorded from the chain.
//   - Polkadot Asset Hub and Westend Asset Hub: Substrate API Sidecar's block (Parity's public
//     Sidecars), whose extrinsics carry the hash Sidecar computed, and its extrinsics-raw, their bytes.
//     KUSAMAASSETHUBT is Westend Asset Hub too: its spec checks the same genesis hash and chain name.
//   - Polymesh: the hash from Polymesh's own indexer (mainnet-graphql.polymesh.network), and the
//     extrinsic's bytes from chain_getBlock on its node (mainnet-rpc.polymesh.network).
//   - Tezos: an operation's hash as the node names it (rpc.tzkt.io, blocks/head/operations), and its
//     signed bytes: the node's own helpers/forge/operations of its branch and contents, then its
//     signature. TzKT's operations index lists the same hash.
//   - Tron: TronGrid's getnowblock and getblockbynum (api.trongrid.io, nile.trongrid.io,
//     api.shasta.trongrid.io), whose transactions carry the txID java-tron computed beside
//     raw_data_hex.
//
// More, read on 14 December 2026 (MAG-6229):
//
//   - Bitcoin: mempool.space's API (mainnet, testnet3, testnet4), a block's txids and each
//     transaction's raw hex, one segwit and one legacy transaction where the block had both.
//   - Bitcoin Cash: Blockchair (mainnet), a block's transaction list and its raw transaction API.
//     BCHT is testnet3 (its spec checks testnet3's block 1500206): an Electrum Cash server's
//     blockchain.transaction.id_from_pos and transaction.get (blackie.c3-soft.com), and the
//     tbch.loping.net explorer lists the same txid.
//   - Tron's broadcasttransaction: TronGrid's gettransactionbyid of the transactions above, which gives
//     raw_data in JSON as java-tron writes it, with visible false and true.
//   - The relay chains: Statescan's signed extrinsics (polkadot-api, kusama-api, westend-api and
//     paseo-api.statescan.io), each with its hash, and the extrinsic's bytes from chain_getBlock on the
//     chain's public node (rpc.polkadot.io, kusama-rpc.polkadot.io, westend-rpc.polkadot.io,
//     pas-rpc.stakeworld.io).
//   - Kusama Asset Hub, Paseo Asset Hub and Polymesh testnet: Substrate API Sidecar 20.14.1, run
//     against each chain's public node, whose block's extrinsics carry the hash Sidecar computed, and
//     its extrinsics-raw, their bytes. Polymesh's testnet indexer (testnet-graphql.polymesh.live)
//     lists the same hash.
//   - Celestia: CometBFT's tx_search (mainnet, and Mocha at rpc.celestia-mocha.com), which gives a
//     plain transaction's bytes, and a blob transaction's inner transaction, beside the hash the node
//     computed. Mocha's nodes now report the chain ID mocha-5, where lava-specs names mocha-4.
//   - Stellar v0 envelopes: mainnet's from SDF's history archive (history.stellar.org, the checkpoint
//     at ledger 24999936), a transaction set beside the results archive's hashes; testnet's, a v0
//     envelope submitted to SDF's testnet for this, and the hash Horizon gave it.
//   - The Cosmos chains: testdata/rest_tx_hash/cosmos_vectors.json, each from tx_search on a public
//     node whose network is the spec's chain ID.
const (
	// ledger 65837340
	restTxStellarMainnetTxEnvelope = "AAAAAgAAAADmEc3HhkMZPgH3NGN/BR8aw9fbNzRTE2n7ClcWkU7tSwAAA+gD7JkaAAAAAgAAAAEAAAAAAAAAAAAAAABrFAAlAAAAAAAAAAEAAAAAAAAACAAAAAAq2GL8Uvtu0incwVcr4m5xpogLjEFtFARO8IoQJasicwAAAAAAAAABkU7tSwAAAEB5orHHercGjnqK3HCu6UYl/+nWBR3R8t6YqoQsfGJw3f2uhemRNU+8fz3E7vA+VaLhpF7nvvuLsJg/YLLgfNQK"
	restTxStellarMainnetTxHash     = "527f538809f200aca8c461a58b41226d7e6e223aeb466f10fa012de0d3f92fa3"

	// ledger 65837340
	restTxStellarMainnetFeeBumpEnvelope = "AAAABQAAAAAoD919V3ghaGMz//KnWAnilc9+E/I72ezzH/YBrjG/9wAAAAAALcbAAAAAAgAAAABGgEsO3RipwrHoJPHS8vBAJ2T4rxOo/OlWKceb/RZCPQAAAAAC+Ja2AAdsEgAAAAEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAIAAAABAAAAACgP3X1XeCFoYzP/8qdYCeKVz34T8jvZ7PMf9gGuMb/3AAAAAQAAAAD5/10ZWhpn01LbBwmA88adAHnHM5PE/+jNv36+cfr77QAAAAFVU0RDAAAAADuZETgO/piLoKiQDrHP5E82b32+lGvtB3JA9/Yk3xXFAAAAAAZoUeAAAAABAAAAACgP3X1XeCFoYzP/8qdYCeKVz34T8jvZ7PMf9gGuMb/3AAAAAQAAAACBCUK3onLxtHwlLQxESfcQaG4kgrQqyuekIa8YUyMQZAAAAAFVU0RDAAAAADuZETgO/piLoKiQDrHP5E82b32+lGvtB3JA9/Yk3xXFAAAAAAAmJaAAAAAAAAAAAjGm3kIAAABA+wkR27snthcdXBI9fheKf04yDyLk9xobgEpI8oTPfRIPVmOHi1m6If9ToGmZfe7lGTqi9E8kvq1QtmhCr7inD/0WQj0AAABAWV8kXgzhsqf2hLkpYPvwacCSdIRE55jQtCvY+lLsjbGo0iW5hfADoJhPrJ5E3+lAoc7tEj+PtT04b5QwopdbAAAAAAAAAAABMabeQgAAAECasLcs1RSNGAnmKVozp28k8IZ1ZO/B6jfuqzTcxiX8kh9x8lxcoUW4L/fDFmThofFDZGN5zKdGiWROYWc5QcYG"
	restTxStellarMainnetFeeBumpHash     = "4b259c0c637b500831ac6e40d0ecfc2de331381f4524ac1241627d0195a16a15"

	// ledger 6089832
	restTxStellarTestnetTxEnvelope = "AAAAAgAAAAAH483hCaV6q4t0qvgYz/QwNoT591So+9CfkxHqify7vQAAA+gAXOwwAAAABQAAAAEAAAAAAAAAAAAAAABrFAAhAAAAAAAAAAEAAAAAAAAAAQAAAAAcmAcnVmQ9SJyqc+lTiglfEPhHgVxZhYy/nOL26ZUvrwAAAAAAAAAAAvrwgAAAAAAAAAABify7vQAAAEAIU0uwe8Y1c0L/lxvazEynOvYLYiwRhtmY+f878LeHYpwjrwTmIu5Yf4TvV2tk4Iwxtgdp1thHV4T0NW1DBqwL"
	restTxStellarTestnetTxHash     = "a21b7279e17254f63ae6d95a8a77af54defb1e6be2c5140338ac526ef196c196"

	// ledger 6089835
	restTxStellarTestnetFeeBumpEnvelope = "AAAABQAAAABr9IdGUOd7YSMr163eJWLpE2PaSmRIIm8EaKUxSIcJJwAAAAAAC8l+AAAAAgAAAAAzVEhPK3ovlRdTHNA817TqJnVbZnUEIkZmNNKpYjFTuAAETDQASKAPAAOkwgAAAAEAAAAAAAAAAAAAAABrFAAuAAAAAAAAAAEAAAAAAAAAGAAAAAAAAAABPYzW8bHyk1tX+vK0s5aa6wa9aAgb89mFrsYSbxzvtf8AAAAQc2V0X3ByaWNlX3N0YWJsZQAAAAEAAAAQAAAAAQAAAAwAAAAKAAAAAAAAAAAAAAAAAJiWgAAAAAoAAAAAAAAAAAAAFRrSgVi2AAAACgAAAAAAAAAAAAAABaDbFcwAAAAKAAAAAAAAAAAAAAAAiDuiHAAAAAoAAAAAAAAAAAAAAAAg9QYQAAAACgAAAAAAAAAAAAAAAEF0uyMAAAAKAAAAAAAAAAAAAAAAAAMIoAAAAAoAAAAAAAAAAAAAAAAAo4OUAAAACgAAAAAAAAAAAAAAAADDB2sAAAAKAAAAAAAAAAAAAAAAAKszrgAAAAoAAAAAAAAAAAAAAAAAAChUAAAACgAAAAAAAAAAAAAAAAAbUE8AAAABAAAAAAAAAAAAAAABPYzW8bHyk1tX+vK0s5aa6wa9aAgb89mFrsYSbxzvtf8AAAAQc2V0X3ByaWNlX3N0YWJsZQAAAAEAAAAQAAAAAQAAAAwAAAAKAAAAAAAAAAAAAAAAAJiWgAAAAAoAAAAAAAAAAAAAFRrSgVi2AAAACgAAAAAAAAAAAAAABaDbFcwAAAAKAAAAAAAAAAAAAAAAiDuiHAAAAAoAAAAAAAAAAAAAAAAg9QYQAAAACgAAAAAAAAAAAAAAAEF0uyMAAAAKAAAAAAAAAAAAAAAAAAMIoAAAAAoAAAAAAAAAAAAAAAAAo4OUAAAACgAAAAAAAAAAAAAAAADDB2sAAAAKAAAAAAAAAAAAAAAAAKszrgAAAAoAAAAAAAAAAAAAAAAAAChUAAAACgAAAAAAAAAAAAAAAAAbUE8AAAAAAAAAAQAAAAAAAAACAAAABgAAAAE9jNbxsfKTW1f68rSzlprrBr1oCBvz2YWuxhJvHO+1/wAAABQAAAABAAAAB2bAuHtetIG+WUF11Z5m7JqayJRb4P7E4J9sKL96Fwi+AAAADQAAAAYAAAABPYzW8bHyk1tX+vK0s5aa6wa9aAgb89mFrsYSbxzvtf8AAAAJAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAGAAAAAT2M1vGx8pNbV/rytLOWmusGvWgIG/PZha7GEm8c77X/AAAACQAAAAAAAAAAAAAAAAAAAAEAAAAAAAAABgAAAAE9jNbxsfKTW1f68rSzlprrBr1oCBvz2YWuxhJvHO+1/wAAAAkAAAAAAAAAAAAAAAAAAAACAAAAAAAAAAYAAAABPYzW8bHyk1tX+vK0s5aa6wa9aAgb89mFrsYSbxzvtf8AAAAJAAAAAAAAAAAAAAAAAAAAAwAAAAAAAAAGAAAAAT2M1vGx8pNbV/rytLOWmusGvWgIG/PZha7GEm8c77X/AAAACQAAAAAAAAAAAAAAAAAAAAQAAAAAAAAABgAAAAE9jNbxsfKTW1f68rSzlprrBr1oCBvz2YWuxhJvHO+1/wAAAAkAAAAAAAAAAAAAAAAAAAAFAAAAAAAAAAYAAAABPYzW8bHyk1tX+vK0s5aa6wa9aAgb89mFrsYSbxzvtf8AAAAJAAAAAAAAAAAAAAAAAAAABgAAAAAAAAAGAAAAAT2M1vGx8pNbV/rytLOWmusGvWgIG/PZha7GEm8c77X/AAAACQAAAAAAAAAAAAAAAAAAAAcAAAAAAAAABgAAAAE9jNbxsfKTW1f68rSzlprrBr1oCBvz2YWuxhJvHO+1/wAAAAkAAAAAAAAAAAAAAAAAAAAIAAAAAAAAAAYAAAABPYzW8bHyk1tX+vK0s5aa6wa9aAgb89mFrsYSbxzvtf8AAAAJAAAAAAAAAAAAAAAAAAAACQAAAAAAAAAGAAAAAT2M1vGx8pNbV/rytLOWmusGvWgIG/PZha7GEm8c77X/AAAACQAAAAAAAAAAAAAAAAAAAAoAAAAAAAAABgAAAAE9jNbxsfKTW1f68rSzlprrBr1oCBvz2YWuxhJvHO+1/wAAAAkAAAAAAAAAAAAAAAAAAAALAAAAAAAAAAYAAAABPYzW8bHyk1tX+vK0s5aa6wa9aAgb89mFrsYSbxzvtf8AAAAPAAAACXRpbWVzdGFtcAAAAAAAAAAAGOilAAAAAAAABkwAAAAAAAFiygAAAAFiMVO4AAAAQGCMB29/RonbRbSPiuw6DNGW1mrcBn5mVp/pP/2tgE4xG9zCeCDSHHQZl0U/O/NLz8JFeAPBv7TmU+Zst76cqQkAAAAAAAAAAUiHCScAAABAyWy1AEX4EkEBnt5gBAWtRVHijy6ah3LeOH0FPda3oXlCuBCxebIgXxcRpygwwPQSHuIK96zwc8o0ltvkcIBYBQ=="
	restTxStellarTestnetFeeBumpHash     = "e38aaf11c7214836fa13e58dbc509c8509cb3fd6a6e9971fea0e37b5fbad2ff3"

	// block 34187549
	restTxCosmosHubTxBytes = "CqABCp0BCiMvY29zbW9zLnN0YWtpbmcudjFiZXRhMS5Nc2dEZWxlZ2F0ZRJ2Ci1jb3Ntb3Mxa3BqejZhaGxwNXVxdWEzdGd5Y2RlcmVxeW5qZTY4cTVlYXVlaHISNGNvc21vc3ZhbG9wZXIxdnlnMGZqcXhrZ3d6NzB2bmt6ejl5NnozdDY0Z3J4cjNqZDY5dGwaDwoFdWF0b20SBjYwMDAwMBJoClEKRgofL2Nvc21vcy5jcnlwdG8uc2VjcDI1NmsxLlB1YktleRIjCiEDRtHOk4HiVthrBqzaEzHCGOEEAyDo7Iui7dznpUd+zxUSBAoCCH8Y8QoSEwoNCgV1YXRvbRIEMzM5MBC3vSIaQDTBBgYz0sYl8Glz83loi8EKfLdhhWVT0t458+4SbYk9A6CUuXKIt3Klap9uqkCUmTDOsYsNtxwKcK4k5rwnEhc="
	restTxCosmosHubHash    = "02DC024C94468FCECD86A8E7BEC4501F4765CD5BD581207254B6156E40F89809"

	// COSMOSHUBT (chain ID provider), block 20170468
	restTxCosmosHubTestnetTxBytes = "CrkBCpgBCiMvY29zbW9zLnN0YWtpbmcudjFiZXRhMS5Nc2dEZWxlZ2F0ZRJxCi1jb3Ntb3MxcHpjdjVhdWRwMnd0cHJtcXFocDNla3p0eGN3NjJrcjU4dzZjajUSNGNvc21vc3ZhbG9wZXIxNTl1bXM0d2NoczRrcGd3dDI1ZWRkNG1ydjl3bHFycmFwNGhjOXkaCgoFdWF0b20SATUSHE1pbWljIG1haW5uZXQgYmxvY2sgMzQyMzE1MzgSaQpSCkYKHy9jb3Ntb3MuY3J5cHRvLnNlY3AyNTZrMS5QdWJLZXkSIwohA8dYvpFriKwpi+T+jo+pKo7uuNfRDXvm/aApMLbZrauLEgQKAggBGPbwPBITCg0KBXVhdG9tEgQ1MDAwEMCEPRpA2ZW9XF4Fhr2TdnUVyScZiaSAgo2YpRk/sT8z5eohUAJ2+zgJVln1qUz+BtO+Jemc3yhTGCuNKekqbHf0a3ycXg=="
	restTxCosmosHubTestnetHash    = "44953B729899B47087F65B69606A351E8A71EE5B57262711237208608689E009"

	// block 14289323
	restTxCardanoMainnetCBOR = "84a500d90102818258207b76bef666884c12453b3a2fbe2d7b60815263b79c6e4c0657a5b714661ac468020182a30058391107eb2fb09d9dd6603870ce6f84c8f8506249152173ddf0c77f1f07ecc0bd755d5c4302ffa5c13db9ffda5411beaf51047bfb82250dcf387d011a3246dd16028201d818590138d8799fd8799f581c4263f524836ede0c72680b8ef11ac34fa31f163c29db9c3679688446ffd8799fd8799fd8799f581c4263f524836ede0c72680b8ef11ac34fa31f163c29db9c3679688446ffd8799fd8799fd8799f581cc0bd755d5c4302ffa5c13db9ffda5411beaf51047bfb82250dcf387dffffffffd87a80ff1a001388001a001388005820012dd204b7a3c6d5d410290631d135f95703fc7247a0954067c9dbf32838d0fb9f9f581c30f1fac08a15ef84ea6a5aa04989b1c2ceeb3b437f2c3103df5aca68d87b9f9f9fd8799f4040ff1a3214d096ffff9f9fd8799f581cc48cbb3d5e57ed56e276bc45f99ab39abe94e6cd7ac39fb402da47ad480014df105553444dff1a0603f742ffffffff9f581c267eabb980be6699144e85b24283659838b0746e0fd2f08be1423e70d87980ffffd87980ff825839014263f524836ede0c72680b8ef11ac34fa31f163c29db9c3679688446c0bd755d5c4302ffa5c13db9ffda5411beaf51047bfb82250dcf387d1a3de4db61021a0002c985031a0c36ae6e0f01a100d90102818258201c6847a01a7b6516688780e986ea8691bf84fbef851d2fab2cc9950f8d173958584050354cc793a221855a3c4221115daf421f35e79da89531a57dc05bf9bb733a23762471bb614043a768fe9cb3f4014b3e55abdc071e262d947edae028664ee00cf5f6"
	restTxCardanoMainnetHash = "3fa524c03064af9a3953c2b714f78f4a8134e73393ea236697990ee0b66b7f74"

	// block 5493087
	restTxCardanoPreprodCBOR = "84a400d90102818258202fd4d14c9e2ee7cb613635521f6478435dcf49ffd1b774364d676327cbe592870001818258390095cd0e77d4ffde010f2af770a7220e45e0067ea2bac41c4954063c96b8256e9cfd5a77b4b98b556c0170fdffce713d2e6f140c204fa47d9a1b0000000253fe78eb021a0002af91075820c47ee44417061619d2b405e103592d7b6046a4ecd1038d73ea37e5840d9c9180a100d9010281825820ce3ae46f129506211cd0fcf34a25e5c69de7282af38ec50d92fc4a49e916aa8158400874de8f85d00eb7574c218280e0d199de0def736e47412daba09aef959ec7896951d2b3a7c325a78c3bca3c45e595598b7d858b4d2ca6e4665cd4d4731fc20df5a1190539a6636170706c446973617374657246756e6461760164747970656c646973747269627574696f6e6863616d706169676e782435363665636462622d323065352d346163302d396335392d313636376232356233666230667265636f7264782461323862626436362d333232342d343638642d393064362d3338323337326531316432336468617368784065346135326662333331636532616433616133363363393464303138316531313965336561333736343839306531613638656233323232623666366235396531"
	restTxCardanoPreprodHash = "e69b0728a988947214ab6f32082658755f513882ce81a8058823281aee931d32"

	// block 24012662, extrinsic 2
	restTxPolkadotAssetHubExtrinsic = "0x4902840073d07492e064454d54a6058448755ba9baadb3df437d57a61cb06bbe2109570b009b4b6393af9201f34278862539f10283a8a756e76ddf8a42486bd9437629692d77792da6448c633f8db86efe0e4110fe37ced448d94d9a3e98e2a305650a840235024c0000000a00004526504fbdbbf7ed95869a27c99f2df4c82072a94fac8c05dd1f9df4e61ba42f07e22672f120"
	restTxPolkadotAssetHubHash      = "0x7bc364d910d807d3573189bd535297c6e5f69e6ce07df5d866e3bd19b2d70c85"

	// block 20260099, extrinsic 2
	restTxWestendAssetHubExtrinsic = "0x4d02840092d9a77d1df37348f886454908c26557b741afbeac2c3d835476b9089b1f1c740198979a2bf85d28c49d63de0303b46e8ceb47177772be7578ff11f47aef14b72ae140b374a70f5abc29679fb7313e74f575d490b413bac5d3ef350269ac50b78124015e9202000000000a0300207ecd96dd52aef4df38010d5d78a7900a5751e927c492108b4103f16684da4702286bee"
	restTxWestendAssetHubHash      = "0x79f2f1fc5fd22b6627990747c79fccd6a1de5a18361f2619e5b21ad4417b61c5"

	// block 26698084, extrinsic 1
	restTxPolymeshExtrinsic = "0xcd0284004fd6c4f2f574644714ffaf7431988d34e73fbbc0a61dc17a7a4be89453daae2600eac4d343e0dd3bd18a2094b51bac22acb8adfaf24aa2426d4c86e193f1306bc7a1cfdcd6de2b17c65196a7162b3aa147647a850c7823adaf2608b952da0ecd0b0502850500000528000d584a4cbbfd9a4878d816512894e65918e54fae13df39a6f520fc90caea2fb007391d7f6a26013030323437353565366166323862613700000000000000000000000000000000"
	restTxPolymeshHash      = "0xf162a9361f7adfa0cae8d64a83be6f0f6acc9d1a59c7b386a8341f919f8f6fc2"

	// level 16108332
	restTxTezosMainnetSigned = "550834a090d54e0602e4073f540e5dd7d6b1bb2ea621ff0f7d7d1a3a72dbfd026c009c0bc78ea240fdfb215a3a44088ca63f66e10eee920cc19595699109000001c9629102f4d6f395f3c17baa12be5a0e323932ca00ffff0b726574726163745f61736b000000050080929e0c6c009c0bc78ea240fdfb215a3a44088ca63f66e10eee00c2959569b534ff020001c9629102f4d6f395f3c17baa12be5a0e323932ca00ffff0361736b000000880707070701000000244b54315861436636676b6a466e4b6733516d50666e3667657035336d6f4d766a6b6a314500aba406070705080508030b07070080e1eb17070700010707020000002e07040100000024747a315a73384456786b616a473733553252567736666a574b59546465666e454664747300a80f0707030607070306070700b407030671ffdfbc9f806a9b72e645c240c3400e3cb06ffedfa2da6995d05e63319b6e30c601fbd488d35b3073679737425f1ed31f44cd592dfcc98e036300c65fc03d05"
	restTxTezosMainnetHash   = "onnj8VmiwzPNATTFyiyHbuWvqP9PUErkXmCnDhncGcY3R3RyKnY"

	// level 6218219
	restTxTezosShadownetSigned = "a1b167493b78fb2a99deb18e46f6faedff9f8e98a4c85225a9c417d33cca4394c9029c57f1184c6af248493621c57c7005ea80da772bd203f7ba2fa90400000000b4000000b00027b7e1d8fb4292cca7b57c065ac9f210fcf2250103f898aeed01a0ed5c5b7fc5a3defb0601baaf540c5140f2502f05a93efd710d2984555bb57ecac0c088ab00146b00000000a0fb7e750000000000000000000000000000000000000000000000000000000000820100820000b840d3226adcb864c4a14d1b877df3ebec98596a5041865b0d4e3ce6d6c950402cdaadc274a4022fccfe9f41e79e547c4a1fdbf46f526bef4e7b96300e2f8fa5100fb89614370c31407e84cf2f1bc5a564b2f2370877163f3eb87da2258ba4dd85612d3d61a9f4d1f15fa4cd16e6c68df2b0383f482f08bf1406326aea54cf29fc28"
	restTxTezosShadownetHash   = "ooocJY5MbPr7Hk2jnpTw1L4RP1dNqvfnZ3uwaMoBN8c9NYyjBnN"

	// block 88599470
	restTxTronMainnetRawData   = "0a02ebad2208f0495e97353e1bd240a0dd95b1a4345a65080112610a2d747970652e676f6f676c65617069732e636f6d2f70726f746f636f6c2e5472616e73666572436f6e747261637412300a1541ed6edf8c2c177b62c0873d754e2fdc554698016e1215412f8a451cfb19e00f646f2117ae8a9c2bde6a7c8b1801"
	restTxTronMainnetSignature = "569c9c540a00d500afba3276a010853b34486179273d018d6e5fbe9aed9ff038528656694bc579614f74c1656b1bb4d8ecf68fe606c45b5eac8e1ef1258d2e2e00"
	restTxTronMainnetTxID      = "954afeb990190960a57ba5778aa161c0b0c3f2baf0a1dadbacc8216c09cec6da"

	// block 73308794
	restTxTronNileRawData   = "0a029a782208177934bd1eca484140ebdbc6b1a4345a65080112610a2d747970652e676f6f676c65617069732e636f6d2f70726f746f636f6c2e5472616e73666572436f6e747261637412300a1541780d55bc46ed2cb9fb220729ff509c7edae9ab96121541afd29106e74d1855b42f1a212fe821547ff5ad72183c70ddbd83b1a434"
	restTxTronNileSignature = "2b3210768d1a0a83ec389e1aeb6386359b2bb479f10f5274b16059654daef0f01925ca71367d8d10dd17d1597143d66a8c9fbaa62c2e8db38b550f8f1d4d774301"
	restTxTronNileTxID      = "7f864f4017e491accf5ad9db68b18685d87254db3ff9181fa271a25faba9494f"

	// block 70712058
	restTxTronShastaRawData   = "0a02faf5220892dcd69e009d8bbf40acd1ebb7a4345aae01081f12a9010a31747970652e676f6f676c65617069732e636f6d2f70726f746f636f6c2e54726967676572536d617274436f6e747261637412740a15411b48f41c6dd88f9f127b2074c179b94c5365e52812154142a1e39aefa49290f2b3f9ed688d7cecf86cd6e02244a9059cbb000000000000000000000000ee9c3a6adc4a77f7d24a327fd48001d95c44069800000000000000000000000000000000000000000000000000000000002625a070d8b381b1a43490018087a70e"
	restTxTronShastaSignature = "50e78623965b59a7caf692c9e4117c0d5212abd550c691017955e6340b686a2e669add0186d0eaa4ce9484cd9735dc8c0d849d1b1e847ff9a61475bd26eb34ee01"
	restTxTronShastaTxID      = "09f0a659bdafd87a727f1293e656484dfb5f591f3bffa7a01d910b14aaacdd78"

	// mainnet, block 980160
	restTxBitcoinMainnetSegwitTx   = "01000000000101b13810b27e2453436b1f0e70489335f405177ae607ee61a4238dc263b14068350100000000fdffffff0281de1e000000000017a91485e53250aa46dfa32d1f9eaf8074151d8d7f285787b18c350000000000160014bbbfeced16fa6fc91ba91a7f37827557304096940247304402202ec92348bd2b030324e2999f80c41ff26eb58996e758199ad2a8e5c125c03e21022002f6c6b0f5b1db1336991b276c24db7b1fc48e77f65458a66cfb524cffc530a2012102e8bdf6e03c8806777213810b751418014a1c49df4b859355dd96285e8bae80c800000000"
	restTxBitcoinMainnetSegwitTxID = "84e52b83b2e084c9c10deb1789699d5c64b1b402d698b26ae758142934054c22"

	// mainnet, block 980160
	restTxBitcoinMainnetLegacyTx   = "020000000190c8a2a4012518f7de59f78ef297a8f7eb36af41c8d74f567731898f399e2e8d000000006a47304402203edcb328746e36c77cd21c2ac4d7c871d4714a6321f160b16df6c837bb7bf01d0220284499d29e6e7352cf7b9b979d0c3ae03f9913e496c83f2a6cac6854de65468d012102f854c5018e072c51ebaaf11af624dc5ff32cfe0ef42a0cef3b45c15b9e95895affffffff01697b050000000000160014b1d0d2c97d583b60d186343efd5f08d16714b86a00000000"
	restTxBitcoinMainnetLegacyTxID = "48a7e2f5544c48130ac29a841e15e6c5b275c860f4e2b486c7c4223be9f2b52f"

	// testnet3, block 5415871
	restTxBitcoinTestnet3SegwitTx   = "02000000000101039a196ca1f80708a49dd79f9749ed3f6623102747f1c2a666ff3a53512c39420000000000fdffffff02204e000000000000160014ddb813605db0b7bd5dde46beaf05b97c2aebf5dc10e06b0500000000160014e3aa653fc235dc451c4da78ad90907e67f4ed560024730440220221543f6157f8437a495d80e94e6cd06196735a7b131416cdd4ffa5e3786255a02203505ea475b8cdab6a8746dfefcfe3ecc9b91f46b6ae017d529657fb8c2e58c42012103b22ee36570b3c71d41419fd7a02dbbf88594ecef3716ac4e7286fde59b3241fdbba35200"
	restTxBitcoinTestnet3SegwitTxID = "60fab9ec6dd6720f937ae121dae7eb4f5f80af7060c76717207aba134bea6567"

	// testnet3, block 5415871
	restTxBitcoinTestnet3LegacyTx   = "010000000133a60974fbb3fc89e1e38d769f1cc9fe3406f4cca7942559e33a44b7a1ca68ed090000006a47304402201861694639e5f3637109a0dbfc9f2183a3e5be21cb7157d23e93ca23b2823775022026dee2758d49b653610c9c8f41eebdf0b589e2e069ec5f497cfdb7dcbe22255e01210391e31beaab24cd17970da9581ed3fd67488d695cdffb0b4f63fa6edac0cab1f5ffffffff0a22020000000000001976a9145349477c38387c4878445a453377504f2f2b323288ac22020000000000001976a91478367958756166764b416e2b3351576d5869636588ac22020000000000001976a914584a3146496d6c7a6b4c39462b6d65794b57687688ac22020000000000001976a91469747846732b636c7a5a5151697033396d5a2b7188ac22020000000000001976a9146259335264454943564a5779746f3d7c32377c2388ac22020000000000001976a9144254432d5553442034363837372e30303c3c2d3288ac22020000000000001976a914393532373e3e232323232323232323232323232388ac22020000000000001976a9144254432d5553442323232323232323232323232388ac22020000000000001976a914b15dc77858baa905544219b3ca386029aefb476988acce85fd06000000001976a9144eb9825646d458062d1b59dcc7d54747fe1ded5a88ac00000000"
	restTxBitcoinTestnet3LegacyTxID = "1590b593d42e07ae28fd3db20b0af503395ef546ee366c277035278bccf59edb"

	// testnet4, block 166472
	restTxBitcoinTestnet4SegwitTx   = "02000000000101271b75850303e2ac7f5ac021e6d3e73171ba34c329ddd9f655c103177b1d53590200000000fdffffff02e56204280100000016001474989e7a3caad0d2d0512190970bffc1e59e352f84617e000000000016001435ae9b83cfc3cb3077daddb7ca9dca91aa5818780247304402200c3f8dcbc15dde99b4b5885b0d0c103d270f6351d55290ebc03e6751e6825135022021ba3fd3ad95b5bd57cbdbb02f83bca770b12b07de3c9be88e53762f562ff09c012103969c3de0925060419beab99299feb1ba2d9f06d2a2b9c11a5cdbd1de71e6c855468a0200"
	restTxBitcoinTestnet4SegwitTxID = "2a724005d64784e7a8f55e87cbf13a179981c4659f3c33e1fec2e0797f799111"

	// testnet4, block 166471
	restTxBitcoinTestnet4LegacyTx   = "01000000011530864c5a427c32589711048b81742d6e6c64bd2cfb8bbcaa6f3f93e58f2bb8020000006b483045022100c52248b6b36f80bc6773b7168c2af324ff18cf7a954fd004f6e0db0b21f2c91102201a4de4846b52971667f5f11fcfc8030f48148dd0f179294f00ad20c46c471a14012102fc8b38fcfbe70ff84f162457caaad9b32978093b8e2f59fd86cd4ccdba431bd8ffffffff0139be01000000000017a914aaa916f97e7a3df9250aa4a53d176ea0e3d941928700000000"
	restTxBitcoinTestnet4LegacyTxID = "b297b058ab6d1d5265d608d729539b88a54a0327956a426fc92c55c873277853"

	// block 981710
	restTxBitcoinCashMainnetTx   = "010000000136bb9e112b487c39d3bacd7589758bf26c5430722d69d8af2bca722af509ea65010000006b483045022100c4975bf4081e090d37b8b9a4f651eb0d5e89d184f5b97e26d195ffd7f0179f07022022e063f3f4b8cede1ab7fe0053bee0bbec49c61041ac1392d551120ca0c852a9412102ffb6e3a91efc2d28db91af83b2cd6062901d2ae2d6f369500697606f763697b0ffffffff02929c250e000000001976a914b5e1b24f8007f09b602083bd28fb8c7bf4bdd49188ac2cc4db00000000001976a9146ed30109f77ee85c04544cf70d5424f6ccd39cf788ac00000000"
	restTxBitcoinCashMainnetTxID = "f99aca58e856f854f1f22f0775373eb165d6449d1d8b081c13283c2aa48c5f7c"

	// testnet3, block 1740888
	restTxBitcoinCashTestnetTx   = "0100000001b60de4600cff3ecf880c0c0e46499113fe2a21a75cf2feb94cd3a828b89b16d3010000006441d39216ef5caaabea5e5d46d833b5cef2f1149cacfb88e795d656d2b66516f64bd3b2842d69ca91cb9fe609d6cd73401d6d73e7042e3a0901d985dd57c0f16ac941210342ab0c92f7fa165d20da67e56d4e5c673a6fd1139acd6d2051a14fb4e395858afeffffff02a8840f00000000001976a914bd57036e2f0f5001597f3c760ebb55fe43404df888ac08ffbd32170000001976a914b6ab871fa941bb8a0ba7ecc9743c876f21f2de7988ac57901a00"
	restTxBitcoinCashTestnetTxID = "06bd449595f116bbbf19deff3b79ce01706bb52ab6b78ee4fa92007a4f103df1"

	restTxTronMainnetRawDataJSON        = `{"ref_block_bytes":"ebad","ref_block_hash":"f0495e97353e1bd2","expiration":1796473188000,"contract":[{"parameter":{"value":{"owner_address":"41ed6edf8c2c177b62c0873d754e2fdc554698016e","to_address":"412f8a451cfb19e00f646f2117ae8a9c2bde6a7c8b","amount":1},"type_url":"type.googleapis.com/protocol.TransferContract"},"type":"TransferContract"}]}`
	restTxTronNileRawDataJSON           = `{"ref_block_bytes":"9a78","ref_block_hash":"177934bd1eca4841","expiration":1796473990635,"contract":[{"parameter":{"value":{"owner_address":"41780d55bc46ed2cb9fb220729ff509c7edae9ab96","to_address":"41afd29106e74d1855b42f1a212fe821547ff5ad72","amount":60},"type_url":"type.googleapis.com/protocol.TransferContract"},"type":"TransferContract"}],"timestamp":1796472889053}`
	restTxTronShastaRawDataJSON         = `{"ref_block_bytes":"faf5","ref_block_hash":"92dcd69e009d8bbf","expiration":1796487178412,"contract":[{"parameter":{"value":{"owner_address":"411b48f41c6dd88f9f127b2074c179b94c5365e528","contract_address":"4142a1e39aefa49290f2b3f9ed688d7cecf86cd6e0","data":"a9059cbb000000000000000000000000ee9c3a6adc4a77f7d24a327fd48001d95c44069800000000000000000000000000000000000000000000000000000000002625a0"},"type_url":"type.googleapis.com/protocol.TriggerSmartContract"},"type":"TriggerSmartContract"}],"timestamp":1796472855000,"fee_limit":30000000}`
	restTxTronMainnetVisibleRawDataJSON = `{"ref_block_bytes":"ebad","ref_block_hash":"f0495e97353e1bd2","expiration":1796473188000,"contract":[{"parameter":{"value":{"owner_address":"TXcdy8VnfkXMwfthTCqnrsTMsjjSnPESNc","to_address":"TEJaQEwggCvaJbjm6ZHB6b2HaCXXP8pPrC","amount":1},"type_url":"type.googleapis.com/protocol.TransferContract"},"type":"TransferContract"}]}`

	// Polkadot relay chain, block 34302860, extrinsic 2
	restTxPolkadotExtrinsic = "0x1d038400140c7606ec887b9eed4af2f9ab73d884aca13560960365a8c374dc12fae8d8530156cf51ad8887816f5f972e996d057c8a70dfeefe9e5f05c6b7e250727d44ad0cf2f397f1d3098ee0c0c814b615219a178568bfc5367faee2d9c7afaaa535248375000000016303040c0004000000073a9f7a980313000000079d4f3dcc010104040e010204000100c91f0813010000079d4f3dcc01000d01020400010100140c7606ec887b9eed4af2f9ab73d884aca13560960365a8c374dc12fae8d853a22348a84970"
	restTxPolkadotHash      = "0x19bac3a265d000c05554685ccbe25750e36f1590341dcd9df0cd8feb6bc023ae"

	// Kusama relay chain, block 36498080, extrinsic 2
	restTxKusamaExtrinsic = "0x950284005a6d7f535277a3eff6a42a9d3df8d11ea2fd13217b0678ec1488fce7c69f0a1601ecf2a18917d89995a114cb157b872bb1b4bca7660b3cd993857c9b1f3bdf3a7535c405936406d8a91a26cfee1536f762a08f5f5a10872ba6dcd97153e1dc1d8eb501000000630905000100a10f05000101005a6d7f535277a3eff6a42a9d3df8d11ea2fd13217b0678ec1488fce7c69f0a16050400000007d47a6eb3080000000000"
	restTxKusamaHash      = "0x852e3ec006e6440b3fb081d864f730b37521a49e06121233557fb7aa447b7fa0"

	// Westend relay chain, block 34176025, extrinsic 2
	restTxWestendExtrinsic = "0x49028400207ecd96dd52aef4df38010d5d78a7900a5751e927c492108b4103f16684da4701f625866fc8970fc5ea5164cd65a489e49c2543a0d8185ab6bd5aa0d3aeb04b6a0e5e56efab4c1f59a6c49371cf61f426b050768654ef67ef4b1653e520eb1489540192fa0200000004030092d9a77d1df37348f886454908c26557b741afbeac2c3d835476b9089b1f1c7402286bee"
	restTxWestendHash      = "0x39c18c129debb9fa54d9a970b0c3ac0682b4e1a70c4ae9ebba798b6cbf7fcb1e"

	// Paseo relay chain, block 2298608, extrinsic 2
	restTxPaseoExtrinsic = "0x45028400ae38fbc3eead0339bf28582de783235a881b45706fe2c8ae40624ac00e0d52fd0084f0af975a980bae3ecc4eb22627475764c51d07f77068c65345697cafb424cf978466a7c53357f05050dfe8c3c71911350dfddc19ba423ffc74afac1b50230ac50210000005030088fc3cb29e61e1d5f8ede24a75d9ad1d28c4953fdfe4e93b3ea3edfec5ea96300700e40b5402"
	restTxPaseoHash      = "0x3c763bb41ab3fb2e974e2c63aaa4f6cc9da93df4f05537412eda1edaf76e7f62"

	// Kusama Asset Hub, block 25047357, extrinsic 2
	restTxKusamaAssetHubExtrinsic = "0x15048400e82d6ee00859ad0354e1862cd7cc2524941258a8b07c953856ea33631918067f01a03bc90f8c41adf567e12da2fdc841e739ae48b336095d737e9feec0a05d6848b3e7fc05fefa37199ac9499d72e34d52256e9742fdf1e009824f490646a80b8e1603556b000000280410591254b4f89d9d0616dcdab71c8c44c1f65f84ac28563ba7e523d856dfe5893c131b98280000591254b4f89d9d0616dcdab71c8c44c1f65f84ac28563ba7e523d856dfe5893c131b99280000591238c33fc12487302ed8990b520d090c15eca594130290a2fabcb33831d9f8e45992280000591238c33fc12487302ed8990b520d090c15eca594130290a2fabcb33831d9f8e45993280000"
	restTxKusamaAssetHubHash      = "0x15a1fbeca228a09e4384c37e1dab7bbba301522c18570ea31e8ede77e66711f7"

	// Paseo Asset Hub, block 17022658, extrinsic 2
	restTxPaseoAssetHubExtrinsic = "0x51028400e21bb02f2a82cb1113ff10693093377672925b23f047624c0cfa7a24a8609841010eb41c529bf7c9834d9898b12e9b91a8f84507829b04ed5734ca8d4f1a65c8492fe4f84cf02b4e5fcc43f602f8c3201d5ddee4c26dffa89c218fa53acbc4588e3503edb40000000a030025b308d9f2bb158e90e151bd7fc5c7676568196deeeeeeeeeeeeeeeeeeeeeeee0b00203d88792d"
	restTxPaseoAssetHubHash      = "0x3af03042ee181adc9fcfd0802bbbe63e32f9dee1e0f2945abff56f0f2c85195f"

	// Polymesh testnet, block 27138312, extrinsic 1
	restTxPolymeshTestnetExtrinsic = "0xb90284006006edc19f2bccce180dd461aad04f985f195c88e2978edf8e990a84fae9b68800ed9b60a6ee44c99bd5ec83aaf0606548315089aa2291f2369c970d8175124d124ea08123d052a9bae0687db0266a4976337be0a52708eab25ca87d200d1c3d028b6a0800000528002d0599d80df3ec701503d715c6fb0a792a266d6985fb448f02c978d4762c18e5a10f013000000000000000000000000000000000000000000000000000000000000000"
	restTxPolymeshTestnetHash      = "0x5752560a6694e586840c18389024012d7a1d1619b34666cccf2135a307b70388"

	// celestia, block 16803729: the inner transaction of a blob transaction
	restTxCelestiaMainnetPayForBlobsTxBytes   = "Cp8BCpwBCiAvY2VsZXN0aWEuYmxvYi52MS5Nc2dQYXlGb3JCbG9icxJ4Ci9jZWxlc3RpYTEyajVsbXB5anp5aGphbXc1amFkNjkydW52dGxheDN6NWt4enFtNRIdAAAAAAAAAAAAAAAAAAAAAAAAAHNvbGF4eS1zb3YaAQ0iIOB/mfDlIND0Bp/gOl4Ycyu2l/0xPbvAM9QXCoNXR3DKQgEBEskBClIKRgofL2Nvc21vcy5jcnlwdG8uc2VjcDI1NmsxLlB1YktleRIjCiEC2QTTTtfavfbXwFumG3983nRwMoBX7+zZGNYoZ6YPVTgSBAoCCAEY2IFAEnMKCwoEdXRpYRIDMzEwEPLbBBovY2VsZXN0aWExMmo1bG1weWp6eWhqYW13NWphZDY5MnVudnRsYXgzejVreHpxbTUiL2NlbGVzdGlhMTl3cTM5dnlndnlqbW0zd2xtNm41a3ZudTljdzd3MnQ1a2wzZmYyGkBeyBOLD9yaaTGZCOP+2Y+kOBtwnIvywJltBft0RAI5Uyl0Z2PH8Epz2B9jkSMhUgcLq3gyBS1jUBKb680KCvux"
	restTxCelestiaMainnetPayForBlobsHash      = "B30462339219EE3105ACB5A866B4487F026373BA421E89F22DD0F5C3B6C1E8B0"
	restTxCelestiaMainnetPayForBlobsNamespace = "00000000000000000000000000000000000000736f6c6178792d736f76"

	// celestia, block 16803727
	restTxCelestiaMainnetTxBytes = "CqMBCpQBChwvY29zbW9zLmJhbmsudjFiZXRhMS5Nc2dTZW5kEnQKL2NlbGVzdGlhMWh4dWxkbGd5M2F4N24wNnZxbms3eGptcGFuZmNwcHZwbWE4NHE2Ei9jZWxlc3RpYTFxcDI1NWc4M3JtY2Q0bjRwazRkbmFxNWduMGVoZmFwa2ZtcTI1cRoQCgR1dGlhEgg1MDI0MDA1NhIKMzkwNDg2MjIxMRJoClEKRgofL2Nvc21vcy5jcnlwdG8uc2VjcDI1NmsxLlB1YktleRIjCiECLH7Xahwrd9T2IVNIejVBkIoiMm22n4mrCe2S89fb8qcSBAoCCAEY/SISEwoNCgR1dGlhEgUyNTAwMBCQoQ8aQOGzbWJcHUzTgcHwA2AUtyCKT0DeQYRszigsOsuzbakJFkNp5RwrN/Uvy0DUDZqBRd2WvD31ggiljEUoWQCf3ng="
	restTxCelestiaMainnetHash    = "0BF4A217DE5E4A486E917A84C65C1C39AB76293318340FFB906BC7233E6C7C82"

	// mocha-5, block 3523093: the inner transaction of a blob transaction
	restTxCelestiaMochaPayForBlobsTxBytes   = "Cp8BCpwBCiAvY2VsZXN0aWEuYmxvYi52MS5Nc2dQYXlGb3JCbG9icxJ4Ci9jZWxlc3RpYTF3YXl2ZzQ0c25oNzBuOWtjZzVoMHM0d2pqNzh2M3p6eDkwYXc1bBIdAAAAAAAAAAAAAAAAAAAAAAAAAFBBQ1QtQkFUQ0gaAQ0iIN73TmsLQd3gqRLY0CaeP7lux2NN/0oE61l9He8ZHZAdQgEBEpgBClIKRgofL2Nvc21vcy5jcnlwdG8uc2VjcDI1NmsxLlB1YktleRIjCiEC5h6Tzg1APieir2D1Feb4zbmxBvcHgQOGYN5UQ/P2zrESBAoCCAEY0swuEkIKCwoEdXRpYRIDMjM4EOXPAxovY2VsZXN0aWExd2F5dmc0NHNuaDcwbjlrY2c1aDBzNHdqajc4djN6eng5MGF3NWwaQBbXoPe62Y6RK4QUlPXgrC5hhdVB4onxNoTs+TmD8FiyGOk4SApUErlhvwrUk5btQhe/374A4sM3KwYeDCdm1iU="
	restTxCelestiaMochaPayForBlobsHash      = "A130FFC16DB50343FCA6D7A2E3AE972EDC30FB3102DC5F0289418A2A898B1961"
	restTxCelestiaMochaPayForBlobsNamespace = "00000000000000000000000000000000000000504143542d4241544348"

	// ledger 24999936, from SDF's history archive
	restTxStellarMainnetV0Envelope = "AAAAAJAovADXbHWSCERfsKVGsCp4LOpEG6k0QgtRlbHVJGo/AAAAZAF51R8AAFGrAAAAAQAAAAAAAAAAAAAAAF05U6wAAAAAAAAAAQAAAAAAAAADAAAAAAAAAAFTTFQAAAAAAJQPK68UPPaXsYBL98BptE7vUcYrIrVseDjcjXOV5+6oAAAAAf6G4qAEbCPNOLMqugAAAAAGM3ahAAAAAAAAAAHVJGo/AAAAQNZ2qug9tlaGl6Tp8tbwVwJ19EUEiDKMiCkys2JlA2HgSUzU2JWfxpELezz1RBgveBb/YGXCdMJBDS/1JHW8pgU="
	restTxStellarMainnetV0Hash     = "0a313e29c23e8ecc3cfcea1dd31ccacea8e336e06177ba012af76a9c4fa391b3"

	// ledger 6248849
	restTxStellarTestnetV0Envelope = "AAAAAKYisnO+8y0bW1AZ3WEPYd2P5lwQOSuyIHE8d7DfifWCAAAAZABfWZAAAAABAAAAAQAAAAAAAAAAAAAAAGsgIuQAAAAAAAAAAQAAAAAAAAABAAAAAKYisnO+8y0bW1AZ3WEPYd2P5lwQOSuyIHE8d7DfifWCAAAAAAAAAAAAmJaAAAAAAAAAAAHfifWCAAAAQHiLrHYhuGHObtINdjJ3LKGgtArRti8KCEev4wqU20hzbbM5RPlwoVQLu0KTU53PKRIRBIS7G1OG+c65ObYDxg4="
	restTxStellarTestnetV0Hash     = "cbbb63315fc2e9ed5d043d317dd305039cbaff55b9d4502ebb40f46616efe30a"
)

// restTxStellarForm is a Horizon submit's body, the form Horizon reads.
func restTxStellarForm(envelope string) string {
	return "tx=" + url.QueryEscape(envelope)
}

func restTxSidecarBody(extrinsic string) string {
	return `{"tx":"` + extrinsic + `"}`
}

func restTxCosmosBody(txBytes string) string {
	return `{"tx_bytes":"` + txBytes + `","mode":"BROADCAST_MODE_SYNC"}`
}

func restTxTezosBody(signed string) string {
	return `"` + signed + `"`
}

func restTxHexBytes(t *testing.T, text string) string {
	t.Helper()
	decoded, err := hex.DecodeString(text)
	require.NoError(t, err)
	return string(decoded)
}

// restTxTronBroadcastBody is broadcasttransaction's body, the transaction as java-tron writes it in
// JSON, with visible false. java-tron builds the transaction from raw_data, so txID and raw_data_hex
// are the client's claims.
func restTxTronBroadcastBody(txID, rawDataJSON, rawDataHex, signature string) string {
	return `{"visible":false,"txID":"` + txID + `","raw_data":` + rawDataJSON + `,"raw_data_hex":"` + rawDataHex + `","signature":["` + signature + `"]}`
}

// restTxTronMainnetBroadcast is broadcasttransaction's body of the real mainnet transaction.
func restTxTronMainnetBroadcast() string {
	return restTxTronBroadcastBody(restTxTronMainnetTxID, restTxTronMainnetRawDataJSON, restTxTronMainnetRawData, restTxTronMainnetSignature)
}

// restTxUbiquityBody is a Ubiquity /tx/send body, the signed transaction in hex.
func restTxUbiquityBody(tx string) string {
	return `{"tx":"` + tx + `"}`
}

// restTxBitcoinSynthetic is a transaction with one input and one output, in hex: legacy when witness
// is "", and otherwise with a segwit marker and flag and witness (hex) as its one input's witness.
func restTxBitcoinSynthetic(witness string) string {
	const (
		version  = "02000000"
		input    = "01" + "1111111111111111111111111111111111111111111111111111111111111111" + "00000000" + "00" + "ffffffff"
		output   = "01" + "e803000000000000" + "00"
		lockTime = "00000000"
	)
	if witness == "" {
		return version + input + output + lockTime
	}
	return version + "0001" + input + output + witness + lockTime
}

// restTxProtoBytes is message with field num appended, of the bytes wire type, holding value.
func restTxProtoBytes(message []byte, num protowire.Number, value []byte) []byte {
	message = protowire.AppendTag(message, num, protowire.BytesType)
	return protowire.AppendBytes(message, value)
}

// restTxCelestiaBlob is a Celestia Blob in the namespace the real MsgPayForBlobs names (namespace, its
// version byte and 28-byte ID, in hex): the namespace ID, then 13 zero bytes for the data, the size
// the message names. The data does not enter the hash, so it stands in for the blob, which no public
// node serves.
func restTxCelestiaBlob(t *testing.T, namespace string) []byte {
	t.Helper()
	raw, err := hex.DecodeString(namespace)
	require.NoError(t, err)
	require.Len(t, raw, 1+celestiaNamespaceIDSize, "a namespace: its version byte, then its ID")
	return restTxProtoBytes(restTxProtoBytes(nil, 1, raw[1:]), 2, make([]byte, 13))
}

// restTxCelestiaBlobTx is the base64 of a blob transaction as celestia-app's client writes one
// (celestia-core proto BlobTx): the real inner transaction (innerBase64), then the blobs, then the
// type ID "BLOB".
func restTxCelestiaBlobTx(t *testing.T, innerBase64 string, blobs ...[]byte) string {
	t.Helper()
	inner, err := base64.StdEncoding.DecodeString(innerBase64)
	require.NoError(t, err)
	blobTx := restTxProtoBytes(nil, 1, inner)
	for _, blob := range blobs {
		blobTx = restTxProtoBytes(blobTx, 2, blob)
	}
	return base64.StdEncoding.EncodeToString(restTxProtoBytes(blobTx, 3, []byte(celestiaBlobTxTypeID)))
}

// restTxTronBroadcastHexBody is broadcasthex's body: the whole Transaction in protobuf, raw_data
// (field 1) and its signature (field 2), in hex.
func restTxTronBroadcastHexBody(t *testing.T, rawData, signature string) string {
	t.Helper()
	raw, err := hex.DecodeString(rawData)
	require.NoError(t, err)
	sig, err := hex.DecodeString(signature)
	require.NoError(t, err)
	var transaction []byte
	transaction = protowire.AppendTag(transaction, 1, protowire.BytesType)
	transaction = protowire.AppendBytes(transaction, raw)
	transaction = protowire.AppendTag(transaction, 2, protowire.BytesType)
	transaction = protowire.AppendBytes(transaction, sig)
	return `{"transaction":"` + hex.EncodeToString(transaction) + `","visible":false}`
}

// restTxTronRawDataTwice is broadcasthex's body with the real mainnet raw_data written twice.
func restTxTronRawDataTwice(t *testing.T) string {
	t.Helper()
	raw, err := hex.DecodeString(restTxTronMainnetRawData)
	require.NoError(t, err)
	var transaction []byte
	for range 2 {
		transaction = protowire.AppendTag(transaction, 1, protowire.BytesType)
		transaction = protowire.AppendBytes(transaction, raw)
	}
	return `{"transaction":"` + hex.EncodeToString(transaction) + `"}`
}

// restTxLongPrefix is extrinsic (0x-hex) with its SCALE length prefix written in four bytes, longer
// than it needs: Sidecar would submit it with the short prefix, another transaction's bytes.
func restTxLongPrefix(t *testing.T, extrinsic string) string {
	t.Helper()
	raw, err := hex.DecodeString(strings.TrimPrefix(extrinsic, "0x"))
	require.NoError(t, err)
	length, prefix, ok := scaleCompactLength(raw)
	require.True(t, ok)
	require.Less(t, prefix, 4, "the case under test: a prefix shorter than four bytes")
	long := binary.LittleEndian.AppendUint32(nil, uint32(length)<<2|2)
	return "0x" + hex.EncodeToString(append(long, raw[prefix:]...))
}

// restTxCelestiaWrapped is the base64 of the real Cosmos Hub transaction wrapped as Celestia wraps
// one (celestia-core proto BlobTx and IndexWrapper): the transaction in field 1, one blob with a
// 28-byte namespace (or a share index) in field 2, and the type ID in field 3.
func restTxCelestiaWrapped(t *testing.T, typeID string) string {
	t.Helper()
	inner, err := base64.StdEncoding.DecodeString(restTxCosmosHubTxBytes)
	require.NoError(t, err)
	var wrapped []byte
	wrapped = protowire.AppendTag(wrapped, 1, protowire.BytesType)
	wrapped = protowire.AppendBytes(wrapped, inner)
	if typeID == celestiaBlobTxTypeID {
		var blob []byte
		blob = protowire.AppendTag(blob, 1, protowire.BytesType)
		blob = protowire.AppendBytes(blob, make([]byte, 28))
		blob = protowire.AppendTag(blob, 2, protowire.BytesType)
		blob = protowire.AppendBytes(blob, []byte("blob data"))
		wrapped = protowire.AppendTag(wrapped, 2, protowire.BytesType)
		wrapped = protowire.AppendBytes(wrapped, blob)
	} else {
		wrapped = protowire.AppendTag(wrapped, 2, protowire.BytesType)
		wrapped = protowire.AppendBytes(wrapped, protowire.AppendVarint(nil, 7))
	}
	wrapped = protowire.AppendTag(wrapped, 3, protowire.BytesType)
	wrapped = protowire.AppendBytes(wrapped, []byte(typeID))
	return base64.StdEncoding.EncodeToString(wrapped)
}

// Each chain's formula gives a real transaction the hash its chain's software gave it.
func TestRESTWriteTxHash_RealTransactions(t *testing.T) {
	cases := []struct {
		name, chainID, path, body, want string
	}{
		{"polkadot_asset_hub", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), restTxPolkadotAssetHubHash},
		{"westend_asset_hub", "POLKADOTASSETHUBT", "/transaction", restTxSidecarBody(restTxWestendAssetHubExtrinsic), restTxWestendAssetHubHash},
		{"westend_asset_hub_as_kusamaassethubt", "KUSAMAASSETHUBT", "/transaction", restTxSidecarBody(restTxWestendAssetHubExtrinsic), restTxWestendAssetHubHash},
		{"polymesh", "POLYMESH", "/transaction", restTxSidecarBody(restTxPolymeshExtrinsic), restTxPolymeshHash},
		{"stellar_mainnet", "XLM", "/transactions", restTxStellarForm(restTxStellarMainnetTxEnvelope), restTxStellarMainnetTxHash},
		{"stellar_mainnet_fee_bump", "XLM", "/transactions", restTxStellarForm(restTxStellarMainnetFeeBumpEnvelope), restTxStellarMainnetFeeBumpHash},
		{"stellar_mainnet_async", "XLM", "/transactions_async", restTxStellarForm(restTxStellarMainnetTxEnvelope), restTxStellarMainnetTxHash},
		{"stellar_testnet", "XLMT", "/transactions", restTxStellarForm(restTxStellarTestnetTxEnvelope), restTxStellarTestnetTxHash},
		{"stellar_testnet_fee_bump", "XLMT", "/transactions", restTxStellarForm(restTxStellarTestnetFeeBumpEnvelope), restTxStellarTestnetFeeBumpHash},
		{"cosmos_hub", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), restTxCosmosHubHash},
		{"cosmos_hub_testnet", "COSMOSHUBT", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTestnetTxBytes), restTxCosmosHubTestnetHash},
		// The broadcast path on another chain whose node was checked to hash as CometBFT does.
		{"cosmos_sdk_path_on_a_checked_chain", "OSMOSIS", "cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), restTxCosmosHubHash},
		// The SDK's REST gateway reads the field's camelCase name, txBytes, and prefers it to tx_bytes
		// wherever the body writes it.
		{"cosmos_tx_bytes_camel_case", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"txBytes":"` + restTxCosmosHubTxBytes + `","mode":"BROADCAST_MODE_SYNC"}`, restTxCosmosHubHash},
		{"cosmos_camel_case_after_proto_name", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"CpIBCo8B","txBytes":"` + restTxCosmosHubTxBytes + `"}`, restTxCosmosHubHash},
		{"cosmos_camel_case_before_proto_name", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"txBytes":"` + restTxCosmosHubTxBytes + `","tx_bytes":"CpIBCo8B"}`, restTxCosmosHubHash},
		{"cardano_mainnet", "CARDANO", "/tx/submit", restTxHexBytes(t, restTxCardanoMainnetCBOR), restTxCardanoMainnetHash},
		{"cardano_preprod", "CARDANOT", "/tx/submit", restTxHexBytes(t, restTxCardanoPreprodCBOR), restTxCardanoPreprodHash},
		{"tezos_mainnet", "TEZOS", "/injection/operation", restTxTezosBody(restTxTezosMainnetSigned), restTxTezosMainnetHash},
		{"tezos_shadownet", "TEZOST", "/injection/operation", restTxTezosBody(restTxTezosShadownetSigned), restTxTezosShadownetHash},
		{"tron_mainnet", "TRX", "/wallet/broadcasthex", restTxTronBroadcastHexBody(t, restTxTronMainnetRawData, restTxTronMainnetSignature), restTxTronMainnetTxID},
		{"tron_nile", "TRXN", "/wallet/broadcasthex", restTxTronBroadcastHexBody(t, restTxTronNileRawData, restTxTronNileSignature), restTxTronNileTxID},
		{"tron_shasta", "TRXT", "/wallet/broadcasthex", restTxTronBroadcastHexBody(t, restTxTronShastaRawData, restTxTronShastaSignature), restTxTronShastaTxID},

		// MAG-6229: the submits #917 left reply-only, and the vectors it left owed.
		// Sidecar on the relay chains, on the Asset Hubs and Polymesh testnet with no vector before, and
		// each Asset Hub's /rc/transaction, whose extrinsic is its relay chain's.
		{"polkadot_relay", "POLKADOT", "/transaction", restTxSidecarBody(restTxPolkadotExtrinsic), restTxPolkadotHash},
		{"westend_relay", "POLKADOTT", "/transaction", restTxSidecarBody(restTxWestendExtrinsic), restTxWestendHash},
		{"kusama_asset_hub", "KUSAMAASSETHUB", "/transaction", restTxSidecarBody(restTxKusamaAssetHubExtrinsic), restTxKusamaAssetHubHash},
		{"paseo_asset_hub", "POLKADOTASSETHUBP", "/transaction", restTxSidecarBody(restTxPaseoAssetHubExtrinsic), restTxPaseoAssetHubHash},
		{"polymesh_testnet", "POLYMESHT", "/transaction", restTxSidecarBody(restTxPolymeshTestnetExtrinsic), restTxPolymeshTestnetHash},
		{"polkadot_asset_hub_relay_chain", "POLKADOTASSETHUB", "/rc/transaction", restTxSidecarBody(restTxPolkadotExtrinsic), restTxPolkadotHash},
		{"kusama_asset_hub_relay_chain", "KUSAMAASSETHUB", "/rc/transaction", restTxSidecarBody(restTxKusamaExtrinsic), restTxKusamaHash},
		{"westend_asset_hub_relay_chain", "POLKADOTASSETHUBT", "/rc/transaction", restTxSidecarBody(restTxWestendExtrinsic), restTxWestendHash},
		{"westend_asset_hub_relay_chain_as_kusamaassethubt", "KUSAMAASSETHUBT", "/rc/transaction", restTxSidecarBody(restTxWestendExtrinsic), restTxWestendHash},
		{"paseo_asset_hub_relay_chain", "POLKADOTASSETHUBP", "/rc/transaction", restTxSidecarBody(restTxPaseoExtrinsic), restTxPaseoHash},
		// Stellar's legacy v0 envelope.
		{"stellar_mainnet_v0", "XLM", "/transactions", restTxStellarForm(restTxStellarMainnetV0Envelope), restTxStellarMainnetV0Hash},
		{"stellar_mainnet_v0_async", "XLM", "/transactions_async", restTxStellarForm(restTxStellarMainnetV0Envelope), restTxStellarMainnetV0Hash},
		{"stellar_testnet_v0", "XLMT", "/transactions", restTxStellarForm(restTxStellarTestnetV0Envelope), restTxStellarTestnetV0Hash},
		// Ubiquity's /tx/send on each Bitcoin network, segwit and legacy, and on Bitcoin Cash's.
		{"bitcoin_mainnet_segwit", "BTC", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetSegwitTx), restTxBitcoinMainnetSegwitTxID},
		{"bitcoin_mainnet_legacy", "BTC", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetLegacyTx), restTxBitcoinMainnetLegacyTxID},
		{"bitcoin_testnet3_segwit", "BTCT", "/tx/send", restTxUbiquityBody(restTxBitcoinTestnet3SegwitTx), restTxBitcoinTestnet3SegwitTxID},
		{"bitcoin_testnet3_legacy", "BTCT", "/tx/send", restTxUbiquityBody(restTxBitcoinTestnet3LegacyTx), restTxBitcoinTestnet3LegacyTxID},
		{"bitcoin_testnet4_segwit", "BTCT4", "/tx/send", restTxUbiquityBody(restTxBitcoinTestnet4SegwitTx), restTxBitcoinTestnet4SegwitTxID},
		{"bitcoin_testnet4_legacy", "BTCT4", "/tx/send", restTxUbiquityBody(restTxBitcoinTestnet4LegacyTx), restTxBitcoinTestnet4LegacyTxID},
		{"bitcoin_upper_case_hex", "BTC", "/tx/send", restTxUbiquityBody(strings.ToUpper(restTxBitcoinMainnetSegwitTx)), restTxBitcoinMainnetSegwitTxID},
		{"bitcoin_cash_mainnet", "BCH", "/tx/send", restTxUbiquityBody(restTxBitcoinCashMainnetTx), restTxBitcoinCashMainnetTxID},
		{"bitcoin_cash_testnet", "BCHT", "/tx/send", restTxUbiquityBody(restTxBitcoinCashTestnetTx), restTxBitcoinCashTestnetTxID},
		// java-tron's broadcasttransaction, the transaction in JSON, with visible false and true.
		{"tron_json_mainnet", "TRX", "/wallet/broadcasttransaction", restTxTronMainnetBroadcast(), restTxTronMainnetTxID},
		{"tron_json_nile", "TRXN", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronNileRawDataJSON, restTxTronNileRawData, restTxTronNileSignature), restTxTronNileTxID},
		{"tron_json_shasta", "TRXT", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronShastaTxID, restTxTronShastaRawDataJSON, restTxTronShastaRawData, restTxTronShastaSignature), restTxTronShastaTxID},
		{
			"tron_json_mainnet_visible", "TRX", "/wallet/broadcasttransaction",
			`{"visible":true,"txID":"` + restTxTronMainnetTxID + `","raw_data":` + restTxTronMainnetVisibleRawDataJSON + `,"raw_data_hex":"` + restTxTronMainnetRawData + `","signature":["` + restTxTronMainnetSignature + `"]}`,
			restTxTronMainnetTxID,
		},
		// java-tron takes the recovery ID as 27 or 28 too, and a body with no txID.
		{"tron_json_recovery_id_27", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronMainnetTxID, restTxTronMainnetRawDataJSON, restTxTronMainnetRawData, restTxTronMainnetSignature[:128]+"1b"), restTxTronMainnetTxID},
		{"tron_json_recovery_id_28", "TRXN", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronNileRawDataJSON, restTxTronNileRawData, restTxTronNileSignature[:128]+"1c"), restTxTronNileTxID},
		{"tron_json_no_txid", "TRX", "/wallet/broadcasttransaction", strings.Replace(restTxTronMainnetBroadcast(), `"txID":"`+restTxTronMainnetTxID+`",`, "", 1), restTxTronMainnetTxID},
		// Celestia: a plain transaction's bytes, and a blob transaction's inner transaction.
		{"celestia_mainnet_plain", "CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaMainnetTxBytes), restTxCelestiaMainnetHash},
		{
			"celestia_mainnet_blob", "CELESTIA", "/cosmos/tx/v1beta1/txs",
			restTxCosmosBody(restTxCelestiaBlobTx(t, restTxCelestiaMainnetPayForBlobsTxBytes, restTxCelestiaBlob(t, restTxCelestiaMainnetPayForBlobsNamespace))),
			restTxCelestiaMainnetPayForBlobsHash,
		},
		{
			"celestia_mocha_blob", "CELESTIATM", "/cosmos/tx/v1beta1/txs",
			restTxCosmosBody(restTxCelestiaBlobTx(t, restTxCelestiaMochaPayForBlobsTxBytes, restTxCelestiaBlob(t, restTxCelestiaMochaPayForBlobsNamespace))),
			restTxCelestiaMochaPayForBlobsHash,
		},
		// Mocha's inner transaction sent bare: the node hashes its bytes (and the app refuses a
		// MsgPayForBlobs with no blob, so nothing runs under it).
		{"celestia_mocha_plain", "CELESTIATM", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaMochaPayForBlobsTxBytes), restTxCelestiaMochaPayForBlobsHash},
		// Arabica runs Mocha's software, and no public node of it was found: Mocha's vector checks it.
		{
			"celestia_arabica_as_mocha", "CELESTIATA", "/cosmos/tx/v1beta1/txs",
			restTxCosmosBody(restTxCelestiaBlobTx(t, restTxCelestiaMochaPayForBlobsTxBytes, restTxCelestiaBlob(t, restTxCelestiaMochaPayForBlobsNamespace))),
			restTxCelestiaMochaPayForBlobsHash,
		},
		// A blob with a signer (share version 1), and two blobs: the inner transaction's hash still.
		{
			"celestia_blob_with_signer", "CELESTIA", "/cosmos/tx/v1beta1/txs",
			restTxCosmosBody(restTxCelestiaBlobTx(t, restTxCelestiaMainnetPayForBlobsTxBytes, restTxProtoBytes(
				protowire.AppendVarint(protowire.AppendTag(restTxCelestiaBlob(t, restTxCelestiaMainnetPayForBlobsNamespace), 3, protowire.VarintType), 1), 5, make([]byte, 20)))),
			restTxCelestiaMainnetPayForBlobsHash,
		},
		{
			"celestia_two_blobs", "CELESTIA", "/cosmos/tx/v1beta1/txs",
			restTxCosmosBody(restTxCelestiaBlobTx(t, restTxCelestiaMainnetPayForBlobsTxBytes,
				restTxCelestiaBlob(t, restTxCelestiaMainnetPayForBlobsNamespace), restTxCelestiaBlob(t, restTxCelestiaMochaPayForBlobsNamespace))),
			restTxCelestiaMainnetPayForBlobsHash,
		},
		// A key written twice counts as written last, as the node's parser keeps it.
		{"sidecar_key_written_twice", "POLKADOTASSETHUB", "/transaction", `{"tx":"0x00","tx":"` + restTxPolkadotAssetHubExtrinsic + `"}`, restTxPolkadotAssetHubHash},
		// A key in other case is another key: Sidecar reads tx, never TX.
		{"sidecar_key_in_other_case_is_not_read", "POLKADOTASSETHUB", "/transaction", `{"tx":"` + restTxPolkadotAssetHubExtrinsic + `","TX":"0x0400"}`, restTxPolkadotAssetHubHash},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hash, ok := restWriteTxHash(tc.chainID, tc.path, []byte(tc.body))
			require.True(t, ok)
			require.Equal(t, tc.want, hash)
		})
	}
}

// A Stellar hash starts from the network's passphrase: a mainnet envelope hashed as a testnet one is
// another transaction, and the formula of each chain ID is its own network's.
func TestRESTWriteTxHash_StellarNetworkIsTheChains(t *testing.T) {
	hash, ok := restWriteTxHash("XLMT", "/transactions", []byte(restTxStellarForm(restTxStellarMainnetTxEnvelope)))
	require.True(t, ok)
	require.NotEqual(t, restTxStellarMainnetTxHash, hash)
}

// A chain or submit with no formula names no hash, whatever the body.
func TestRESTWriteTxHash_NoFormula(t *testing.T) {
	for _, tc := range []struct{ chainID, path, body string }{
		{"ETH1", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic)},
		{"POLKADOTASSETHUB", "/transaction/dry-run", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic)},
		// A chain serving the broadcast path whose node no one checked.
		{"NEWCOSMOSCHAIN", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes)},
		// The same Ubiquity submit on chains whose serialization was not checked: Litecoin's MWEB,
		// Zcash's v5 transactions.
		{"LTC", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetLegacyTx)},
		{"ZCASH", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetLegacyTx)},
		{"DOGE", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetLegacyTx)},
		// Bitcoin's other REST POST, an unsigned transaction's build.
		{"BTC", "/tx/create", restTxUbiquityBody(restTxBitcoinMainnetLegacyTx)},
		{"TEZOS", "/injection/block", restTxTezosBody(restTxTezosMainnetSigned)},
		{"", "", ""},
	} {
		hash, ok := restWriteTxHash(tc.chainID, tc.path, []byte(tc.body))
		require.False(t, ok, "%s %s", tc.chainID, tc.path)
		require.Empty(t, hash)
	}
}

// A body a formula cannot read names no hash: nothing guessed, and nothing panics.
func TestRESTWriteTxHash_UnreadableBodies(t *testing.T) {
	stellarEnvelope, err := base64.StdEncoding.DecodeString(restTxStellarMainnetTxEnvelope)
	require.NoError(t, err)
	unknownTypeEnvelope := append([]byte{0, 0, 0, 1}, stellarEnvelope[4:]...)
	badSignatureSize := append([]byte{}, stellarEnvelope...)
	badSignatureSize[len(badSignatureSize)-64-4+3] = 65 // the last signature's length, over 64
	lastFourZero := append([]byte{}, stellarEnvelope...)
	copy(lastFourZero[len(lastFourZero)-4:], []byte{0, 0, 0, 0})
	cardano := restTxHexBytes(t, restTxCardanoMainnetCBOR)
	require.True(t, strings.HasSuffix(cardano, "\xf5\xf6"), "the case under test: the validity flag, then no auxiliary data")
	cardanoBreaks := strings.TrimSuffix(cardano, "\xf5\xf6") + "\xff\xff\xf6"

	// Bitcoin: the real legacy transaction with its input count, 1, written in three bytes.
	require.Equal(t, "01", restTxBitcoinMainnetLegacyTx[8:10], "the case under test: one input, its count in one byte")
	bitcoinLongCount := restTxBitcoinMainnetLegacyTx[:8] + "fd0100" + restTxBitcoinMainnetLegacyTx[10:]
	require.Equal(t, "0001", restTxBitcoinMainnetSegwitTx[8:12], "the case under test: a segwit marker and flag")
	bitcoinFlagTwo := restTxBitcoinMainnetSegwitTx[:8] + "0002" + restTxBitcoinMainnetSegwitTx[12:]

	// Tron: the real mainnet transaction with one part changed.
	tronBody := restTxTronMainnetBroadcast()
	tronVisible := `{"visible":true,"raw_data":` + restTxTronMainnetVisibleRawDataJSON + `,"raw_data_hex":"` + restTxTronMainnetRawData + `","signature":["` + restTxTronMainnetSignature + `"]}`
	require.True(t, strings.HasSuffix(restTxTronMainnetRawData, "1801"), "the case under test: the amount, 1, last")
	tronOtherAmount := strings.TrimSuffix(restTxTronMainnetRawData, "1801") + "1802"
	const tronOwner, tronTo = "41ed6edf8c2c177b62c0873d754e2fdc554698016e", "412f8a451cfb19e00f646f2117ae8a9c2bde6a7c8b"
	const tronOwnerBase58 = "TXcdy8VnfkXMwfthTCqnrsTMsjjSnPESNc"
	require.Contains(t, restTxTronMainnetRawDataJSON, `"owner_address":"`+tronOwner+`"`)
	require.Contains(t, restTxTronMainnetVisibleRawDataJSON, `"owner_address":"`+tronOwnerBase58+`"`)
	var tronContract struct {
		Contract []json.RawMessage `json:"contract"`
	}
	require.NoError(t, json.Unmarshal([]byte(restTxTronMainnetRawDataJSON), &tronContract))
	tronTwoContracts := strings.Replace(tronBody, string(tronContract.Contract[0]), string(tronContract.Contract[0])+","+string(tronContract.Contract[0]), 1)

	// Celestia: blob transactions not in their plain form. Each is one some reading of a BlobTx takes
	// otherwise, or one celestia-core does not unwrap and that names no hash as plain bytes either.
	celestiaInner, err := base64.StdEncoding.DecodeString(restTxCelestiaMainnetPayForBlobsTxBytes)
	require.NoError(t, err)
	celestiaBlob := restTxCelestiaBlob(t, restTxCelestiaMainnetPayForBlobsNamespace)
	celestiaBlobTx := func(fields ...[]byte) string {
		return restTxCosmosBody(base64.StdEncoding.EncodeToString(slices.Concat(fields...)))
	}
	field := func(num protowire.Number, value []byte) []byte { return restTxProtoBytes(nil, num, value) }
	blobType := field(3, []byte(celestiaBlobTxTypeID))
	shortNamespace := restTxProtoBytes(restTxProtoBytes(nil, 1, make([]byte, celestiaNamespaceIDSize+1)), 2, []byte("data"))
	// Each blob below is a copy: appended to celestiaBlob itself, one would overwrite another's bytes.
	dataTwice := restTxProtoBytes(slices.Clone(celestiaBlob), 2, []byte("data"))
	signerVarint := protowire.AppendVarint(protowire.AppendTag(append([]byte{}, celestiaBlob...), 5, protowire.VarintType), 1)
	unknownBlobField := restTxProtoBytes(slices.Clone(celestiaBlob), 6, []byte("x"))
	// A BlobTx's or a Blob's own field also written in another wire type than its own: celestia-core
	// reads no BlobTx in such bytes and hashes them whole, and their type ID BLOB keeps them from
	// naming that hash either.
	innerVarint := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), 1)
	innerFixed64 := protowire.AppendFixed64(protowire.AppendTag(nil, 1, protowire.Fixed64Type), 1)
	typeFixed32 := protowire.AppendFixed32(protowire.AppendTag(nil, 3, protowire.Fixed32Type), 1)
	blobsGroup := protowire.AppendTag(protowire.AppendTag(nil, 2, protowire.StartGroupType), 2, protowire.EndGroupType)
	namespaceFixed32 := protowire.AppendFixed32(protowire.AppendTag(slices.Clone(celestiaBlob), 1, protowire.Fixed32Type), 1)

	cases := []struct {
		name, chainID, path, body string
	}{
		{"sidecar_empty", "POLKADOTASSETHUB", "/transaction", ``},
		{"sidecar_no_tx", "POLKADOTASSETHUB", "/transaction", `{}`},
		{"sidecar_not_0x", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(strings.TrimPrefix(restTxPolkadotAssetHubExtrinsic, "0x"))},
		{"sidecar_not_hex", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody("0xzz")},
		{"sidecar_only_0x", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody("0x")},
		{"cosmos_no_tx_bytes", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"tx":{"body":{}},"mode":"BROADCAST_MODE_SYNC"}`},
		{"cosmos_not_base64", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody("!!")},
		{"stellar_json", "XLM", "/transactions", `{"tx":"` + restTxStellarMainnetTxEnvelope + `"}`},
		{"stellar_bad_escape", "XLM", "/transactions", `tx=%zz`},
		{"stellar_not_base64", "XLM", "/transactions", `tx=!!!!`},
		{"stellar_unknown_envelope_type", "XLM", "/transactions", restTxStellarForm(base64.StdEncoding.EncodeToString(unknownTypeEnvelope))},
		{"stellar_unaligned", "XLM", "/transactions", restTxStellarForm(base64.StdEncoding.EncodeToString(stellarEnvelope[:len(stellarEnvelope)-1]))},
		{"stellar_signature_over_64", "XLM", "/transactions", restTxStellarForm(base64.StdEncoding.EncodeToString(badSignatureSize))},
		// A last signature ending in four zero bytes also reads as an empty signatures array at the
		// envelope's last four bytes: two offsets fit, so where the transaction ends is not known.
		{"stellar_two_signature_offsets", "XLM", "/transactions", restTxStellarForm(base64.StdEncoding.EncodeToString(lastFourZero))},
		{"cardano_empty", "CARDANO", "/tx/submit", ``},
		{"cardano_hex_text", "CARDANO", "/tx/submit", restTxCardanoMainnetCBOR},
		{"cardano_trailing_byte", "CARDANO", "/tx/submit", cardano + "\x00"},
		{"cardano_truncated", "CARDANO", "/tx/submit", cardano[:len(cardano)-1]},
		{"cardano_not_an_array", "CARDANO", "/tx/submit", "\xa0"},
		{"cardano_two_items", "CARDANO", "/tx/submit", "\x82\xa0\xa0"},
		{"cardano_body_not_a_map", "CARDANO", "/tx/submit", "\x84\x80\xa0\xf5\xf6"},
		// The real transaction with two breaks where its validity flag was: no node decodes it.
		{"cardano_breaks_as_an_item", "CARDANO", "/tx/submit", cardanoBreaks},
		{"tezos_not_a_string", "TEZOS", "/injection/operation", `{"op":"00"}`},
		{"tezos_not_hex", "TEZOS", "/injection/operation", `"zz"`},
		{"tezos_empty", "TEZOS", "/injection/operation", `""`},
		{"tron_no_raw_data", "TRX", "/wallet/broadcasttransaction", `{"txID":"` + restTxTronMainnetTxID + `"}`},
		{"tron_hex_not_proto", "TRX", "/wallet/broadcasthex", `{"transaction":"ff"}`},
		{"tron_hex_no_raw_data", "TRX", "/wallet/broadcasthex", `{"transaction":"1200"}`},
		// java-tron reads "transaction" by its exact key.
		{"tron_hex_key_in_other_case", "TRX", "/wallet/broadcasthex", strings.Replace(restTxTronBroadcastHexBody(t, restTxTronMainnetRawData, restTxTronMainnetSignature), `"transaction"`, `"Transaction"`, 1)},
		{"tron_hex_not_a_string", "TRX", "/wallet/broadcasthex", `{"transaction":12}`},
		// java-tron merges a raw_data written twice into one message and hashes that.
		{"tron_hex_raw_data_twice", "TRX", "/wallet/broadcasthex", restTxTronRawDataTwice(t)},
		// Sidecar reads tx by its exact key, and submits only the bytes the length prefix gives,
		// with the prefix in its shortest form.
		{"sidecar_key_in_other_case", "POLKADOTASSETHUB", "/transaction", `{"TX":"` + restTxPolkadotAssetHubExtrinsic + `"}`},
		{"sidecar_trailing_byte", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic + "00")},
		{"sidecar_missing_byte", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic[:len(restTxPolkadotAssetHubExtrinsic)-2])},
		{"sidecar_prefix_not_shortest", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxLongPrefix(t, restTxPolkadotAssetHubExtrinsic))},
		{"cosmos_key_in_other_case", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"TX_BYTES":"` + restTxCosmosHubTxBytes + `"}`},
		// Both written: the gateway takes txBytes, whatever tx_bytes holds.
		{"cosmos_camel_case_wins_and_reads_no_tx", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"` + restTxCosmosHubTxBytes + `","txBytes":"CpIBCo8B"}`},
		{"cosmos_camel_case_wins_before_proto_name", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"txBytes":"CpIBCo8B","tx_bytes":"` + restTxCosmosHubTxBytes + `"}`},
		{"cosmos_camel_case_null", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"txBytes":null,"tx_bytes":"` + restTxCosmosHubTxBytes + `"}`},
		// A txBytes that is no string is still the field the gateway reads, and it refuses the body.
		{"cosmos_camel_case_not_a_string", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"txBytes":5,"tx_bytes":"` + restTxCosmosHubTxBytes + `"}`},
		// Celestia's node hashes the transaction inside a blob transaction, or inside an index
		// wrapper, not the bytes sent: the request names no hash, and relay_end keeps the reply's.
		{"cosmos_blob_tx", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaWrapped(t, celestiaBlobTxTypeID))},
		{"cosmos_index_wrapper", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaWrapped(t, celestiaIndexWrapperTypeID))},
		{"cosmos_not_protobuf", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(base64.StdEncoding.EncodeToString([]byte{0xff, 0xff}))},

		// Bitcoin: bytes bitcoind's decoder refuses, or reads as other bytes.
		{"bitcoin_empty", "BTC", "/tx/send", ``},
		{"bitcoin_no_tx", "BTC", "/tx/send", `{}`},
		{"bitcoin_tx_not_a_string", "BTC", "/tx/send", `{"tx":5}`},
		{"bitcoin_not_hex", "BTC", "/tx/send", restTxUbiquityBody("zz")},
		{"bitcoin_0x_prefix", "BTC", "/tx/send", restTxUbiquityBody("0x" + restTxBitcoinMainnetLegacyTx)},
		{"bitcoin_trailing_byte", "BTC", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetLegacyTx + "00")},
		{"bitcoin_missing_byte", "BTC", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetSegwitTx[:len(restTxBitcoinMainnetSegwitTx)-2])},
		{"bitcoin_compact_size_not_shortest", "BTC", "/tx/send", restTxUbiquityBody(bitcoinLongCount)},
		{"bitcoin_segwit_flag_not_one", "BTC", "/tx/send", restTxUbiquityBody(bitcoinFlagTwo)},
		// Every witness stack empty: the node's "Superfluous witness record".
		{"bitcoin_segwit_witness_all_empty", "BTC", "/tx/send", restTxUbiquityBody(restTxBitcoinSynthetic("00"))},
		// No input: on a segwit chain the zero is a marker whose flag is zero, and on Bitcoin Cash no
		// transaction at all.
		{"bitcoin_no_input", "BTC", "/tx/send", restTxUbiquityBody("02000000" + "00" + "00" + "00000000")},
		{"bitcoin_cash_no_input", "BCH", "/tx/send", restTxUbiquityBody("02000000" + "00" + "00" + "00000000")},
		// Bitcoin Cash reads no witness: a segwit transaction's marker is a count of no input.
		{"bitcoin_cash_segwit", "BCH", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetSegwitTx)},
		// Ubiquity's parser is not public: a key in another case may be read as tx, or not.
		{"bitcoin_key_in_other_case", "BTC", "/tx/send", `{"TX":"` + restTxBitcoinMainnetLegacyTx + `"}`},
		{"bitcoin_key_in_two_cases", "BTC", "/tx/send", `{"tx":"` + restTxBitcoinMainnetLegacyTx + `","Tx":"` + restTxBitcoinMainnetSegwitTx + `"}`},

		// Tron's broadcasttransaction: a claim no signature proves.
		{"tron_json_txid_not_raw_data_hex", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawDataJSON, restTxTronMainnetRawData, restTxTronMainnetSignature)},
		{"tron_json_txid_not_a_string", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronBody, `"txID":"`+restTxTronMainnetTxID+`"`, `"txID":5`, 1)},
		// raw_data_hex changed, and txID left out: the signature recovers to another key than the owner's.
		{
			"tron_json_raw_data_hex_changed", "TRX", "/wallet/broadcasttransaction",
			`{"raw_data":` + restTxTronMainnetRawDataJSON + `,"raw_data_hex":"` + tronOtherAmount + `","signature":["` + restTxTronMainnetSignature + `"]}`,
		},
		{"tron_json_owner_not_the_signer", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronBody, `"owner_address":"`+tronOwner+`"`, `"owner_address":"`+tronTo+`"`, 1)},
		{"tron_json_owner_0x", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronBody, `"owner_address":"`+tronOwner+`"`, `"owner_address":"0x`+tronOwner+`"`, 1)},
		{"tron_json_owner_base58_not_visible", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronVisible, `"visible":true`, `"visible":false`, 1)},
		{"tron_json_owner_hex_visible", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronBody, `"visible":false`, `"visible":true`, 1)},
		{"tron_json_visible_not_a_boolean", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronVisible, `"visible":true`, `"visible":"true"`, 1)},
		{"tron_json_owner_bad_checksum", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronVisible, tronOwnerBase58, tronOwnerBase58[:len(tronOwnerBase58)-1]+"d", 1)},
		{"tron_json_two_contracts", "TRX", "/wallet/broadcasttransaction", tronTwoContracts},
		{"tron_json_no_raw_data", "TRX", "/wallet/broadcasttransaction", `{"raw_data_hex":"` + restTxTronMainnetRawData + `","signature":["` + restTxTronMainnetSignature + `"]}`},
		{"tron_json_no_signature", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronBody, `"signature":["`+restTxTronMainnetSignature+`"]`, `"signature":[]`, 1)},
		{"tron_json_signature_short", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronBody, restTxTronMainnetSignature, restTxTronMainnetSignature[:128], 1)},
		{"tron_json_recovery_id_2", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronBody, restTxTronMainnetSignature, restTxTronMainnetSignature[:128]+"02", 1)},
		{"tron_json_raw_data_hex_not_hex", "TRX", "/wallet/broadcasttransaction", strings.Replace(tronBody, restTxTronMainnetRawData, "zz", 1)},

		// Celestia: a plain transaction no reading unwraps names its bytes' hash; anything else names none.
		{"celestia_index_wrapper", "CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaWrapped(t, celestiaIndexWrapperTypeID))},
		{"celestia_not_protobuf", "CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(base64.StdEncoding.EncodeToString([]byte{0xff, 0xff}))},
		{"celestia_blob_type_twice", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, celestiaBlob), blobType, blobType)},
		{"celestia_blob_inner_twice", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(1, celestiaInner), field(2, celestiaBlob), blobType)},
		{"celestia_blob_inner_empty", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, nil), field(2, celestiaBlob), blobType)},
		{"celestia_blob_no_blob", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), blobType)},
		{"celestia_blob_unknown_field", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, celestiaBlob), blobType, field(4, []byte("x")))},
		{"celestia_blob_inner_also_varint", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, celestiaBlob), blobType, innerVarint)},
		{"celestia_blob_inner_also_fixed64", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, celestiaBlob), blobType, innerFixed64)},
		{"celestia_blob_type_also_fixed32", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, celestiaBlob), blobType, typeFixed32)},
		{"celestia_blob_blobs_also_group", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, celestiaBlob), blobsGroup, blobType)},
		{"celestia_blob_namespace_also_fixed32", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, namespaceFixed32), blobType)},
		{"celestia_blob_namespace_not_28_bytes", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, shortNamespace), blobType)},
		{"celestia_blob_field_twice", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, dataTwice), blobType)},
		{"celestia_blob_signer_not_bytes", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, signerVarint), blobType)},
		{"celestia_blob_unknown_blob_field", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, unknownBlobField), blobType)},
		{"celestia_blob_not_protobuf", "CELESTIA", "/cosmos/tx/v1beta1/txs", celestiaBlobTx(field(1, celestiaInner), field(2, []byte{0xff}), blobType)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hash, ok := restWriteTxHash(tc.chainID, tc.path, []byte(tc.body))
			require.False(t, ok)
			require.Empty(t, hash)
		})
	}
}

// Every prefix of every real body is read without a panic, and names no hash: a cut JSON body does not
// parse, and a cut CBOR transaction is not one item. A Stellar form is the exception, checked for no
// panic only: an envelope cut on a 4-byte boundary may still end in what reads as a signatures array,
// and names the hash of what it holds. Horizon refuses such an envelope, so no transaction ran under
// that hash.
func TestRESTWriteTxHash_TruncatedBodiesNeverPanic(t *testing.T) {
	bodies := []struct {
		chainID, path, body string
		cutNamesNone        bool
	}{
		{"POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), true},
		{"XLM", "/transactions", restTxStellarForm(restTxStellarMainnetFeeBumpEnvelope), false},
		{"CARDANO", "/tx/submit", restTxHexBytes(t, restTxCardanoMainnetCBOR), true},
		{"TEZOS", "/injection/operation", restTxTezosBody(restTxTezosMainnetSigned), true},
		{"TRX", "/wallet/broadcasthex", restTxTronBroadcastHexBody(t, restTxTronMainnetRawData, restTxTronMainnetSignature), true},
		{"TRX", "/wallet/broadcasttransaction", restTxTronMainnetBroadcast(), true},
		{"COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), true},
		{"CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaBlobTx(t, restTxCelestiaMainnetPayForBlobsTxBytes, restTxCelestiaBlob(t, restTxCelestiaMainnetPayForBlobsNamespace))), true},
		{"BTC", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetSegwitTx), true},
		{"XLM", "/transactions", restTxStellarForm(restTxStellarMainnetV0Envelope), false},
	}
	for _, b := range bodies {
		for cut := range len(b.body) {
			hash, ok := restWriteTxHash(b.chainID, b.path, []byte(b.body[:cut]))
			if b.cutNamesNone {
				require.False(t, ok, "%s cut at %d", b.chainID, cut)
				require.Empty(t, hash)
			}
		}
	}
}

// The CBOR reader takes items of indefinite length, and refuses a nesting deeper than its bound.
func TestCBORItemEnd(t *testing.T) {
	cases := []struct {
		name string
		data string
		end  int
		ok   bool
	}{
		{"unsigned_inline", "\x17", 1, true},
		{"unsigned_8_bytes", "\x1b\x00\x00\x00\x00\x00\x00\x00\x01", 9, true},
		{"reserved_info", "\x1c", 0, false},
		{"bytes", "\x43abc", 4, true},
		{"bytes_short", "\x43ab", 0, false},
		{"indefinite_bytes", "\x5f\x41a\x42bc\xff", 7, true},
		{"indefinite_bytes_text_chunk", "\x5f\x61a\xff", 0, false},
		{"indefinite_array", "\x9f\x01\x02\xff", 4, true},
		{"indefinite_map", "\xbf\x01\x02\xff", 4, true},
		{"indefinite_array_unclosed", "\x9f\x01\x02", 0, false},
		{"indefinite_unsigned", "\x1f", 0, false},
		{"break_alone", "\xff", 0, false},
		// Only strings, arrays and maps take an indefinite length, and a break ends only one of them
		// (RFC 8949 section 3.2): these heads, followed by a break, are no item.
		{"indefinite_unsigned_with_break", "\x1f\xff", 0, false},
		{"indefinite_negative_with_break", "\x3f\xff", 0, false},
		{"indefinite_tag_with_break", "\xdf\xff", 0, false},
		{"break_with_break", "\xff\xff", 0, false},
		{"tag", "\xd9\x01\x02\x80", 4, true},
		{"array_count_over_bytes", "\x9a\xff\xff\xff\xff\x00", 0, false},
		{"map_count_over_bytes", "\xbb\xff\xff\xff\xff\xff\xff\xff\xff", 0, false},
		{"float64", "\xfb\x3f\xf0\x00\x00\x00\x00\x00\x00", 9, true},
		// Read from depth 1, so the innermost item of n nested arrays is at depth n+1.
		{"nested_too_deep", strings.Repeat("\x81", cborMaxDepth) + "\x00", 0, false},
		{"nested_at_bound", strings.Repeat("\x81", cborMaxDepth-1) + "\x00", cborMaxDepth, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			end, ok := cborItemEnd([]byte(tc.data), 0, 1)
			require.Equal(t, tc.ok, ok)
			if tc.ok {
				require.Equal(t, tc.end, end)
			}
		})
	}
}

// The SCALE compact reader takes each mode, and refuses a value not in its shortest form, as the
// chain's own decoder does.
func TestSCALECompactLength(t *testing.T) {
	cases := []struct {
		name  string
		data  []byte
		value uint64
		size  int
		ok    bool
	}{
		{"single_byte", []byte{0xfc}, 63, 1, true},
		{"two_bytes", []byte{0x01, 0x01}, 64, 2, true},
		{"two_bytes_not_shortest", []byte{0x05, 0x00}, 1, 2, false},
		{"two_bytes_short", []byte{0x01}, 0, 0, false},
		{"four_bytes", []byte{0x02, 0x00, 0x01, 0x00}, 1 << 14, 4, true},
		{"four_bytes_not_shortest", []byte{0xfe, 0xff, 0x00, 0x00}, 0, 4, false},
		{"big", []byte{0x03, 0x00, 0x00, 0x00, 0x40}, 1 << 30, 5, true},
		{"big_not_shortest", []byte{0x03, 0xff, 0xff, 0xff, 0x00}, 0, 0, false},
		// Over the four-byte bound, in five bytes whose top one is zero: four would do.
		{"big_top_byte_zero", []byte{0x07, 0x00, 0x00, 0x00, 0x40, 0x00}, 0, 0, false},
		// Under the four-byte bound, though its top byte is not zero: the four-byte mode would do.
		{"big_under_four_byte_bound", []byte{0x03, 0x00, 0x00, 0x00, 0x01}, 0, 0, false},
		{"big_over_64_bits", append([]byte{0x17}, make([]byte, 9)...), 0, 0, false},
		{"empty", nil, 0, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			value, size, ok := scaleCompactLength(tc.data)
			require.Equal(t, tc.ok, ok)
			if tc.ok {
				require.Equal(t, tc.value, value)
				require.Equal(t, tc.size, size)
			}
		})
	}
}

// restTxSpecJSON is a REST spec whose one POST collection holds the submits the cases below send,
// each a write (stateful), as the chains' specs mark them.
const restTxSpecJSON = `{
  "index": "%s", "name": "rest tx hash test", "enabled": true, "average_block_time": 6000,
  "api_collections": [{
    "enabled": true,
    "collection_data": {"api_interface": "rest", "internal_path": "", "type": "POST", "add_on": ""},
    "apis": [
      {"name": "/transaction", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}},
      {"name": "/transactions", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}},
      {"name": "/transactions_async", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}},
      {"name": "/cosmos/tx/v1beta1/txs", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}},
      {"name": "/wallet/broadcasttransaction", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}},
      {"name": "/wallet/broadcasthex", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}},
      {"name": "/tx/submit", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}},
      {"name": "/injection/operation", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}},
      {"name": "/rc/transaction", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}},
      {"name": "/tx/send", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}}
    ]
  }]
}`

func restTxParser(t *testing.T, chainID string) chainlib.ChainParser {
	t.Helper()
	var spec spectypes.Spec
	require.NoError(t, json.Unmarshal([]byte(strings.Replace(restTxSpecJSON, "%s", chainID, 1)), &spec))
	parser, err := chainlib.NewRestChainParser()
	require.NoError(t, err)
	parser.SetSpec(spec)
	return parser
}

// relay_end names a REST submit's transaction by the hash its reply names, and with none, by its
// chain's formula over the request: a reply that names another hash than the formula's is the node's
// own word, and wins.
func TestRelayEnd_RESTWriteTxHashReplyThenRequest(t *testing.T) {
	read := func(t *testing.T, chainID, url, body, reply string) *relayEnd {
		t.Helper()
		server := newRelayEndServer(t, chainID, spectypes.APIInterfaceRest, restTxParser(t, chainID))
		protocolMessage, err := server.ParseRelay(context.Background(), url, body, http.MethodPost, relayEndNoCustomerID, "", nil)
		require.NoError(t, err)
		end := server.newRelayEnd(context.Background(), protocolMessage, time.Now(), nil)
		require.True(t, end.stateful, "the case under test: a write")
		end.readTransaction(protocolMessage, []byte(reply))
		return end
	}
	cases := []struct {
		name, chainID, url, body, reply, want string
	}{
		// No reply (a write nobody answered): the formula's hash.
		{"sidecar_no_reply", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), "", restTxPolkadotAssetHubHash},
		{"horizon_no_reply", "XLMT", "/transactions", restTxStellarForm(restTxStellarTestnetTxEnvelope), "", restTxStellarTestnetTxHash},
		{"cardano_no_reply", "CARDANO", "/tx/submit", restTxHexBytes(t, restTxCardanoMainnetCBOR), "", restTxCardanoMainnetHash},
		{"tezos_no_reply", "TEZOS", "/injection/operation", restTxTezosBody(restTxTezosMainnetSigned), "", restTxTezosMainnetHash},
		{"tron_hex_no_reply", "TRXT", "/wallet/broadcasthex", restTxTronBroadcastHexBody(t, restTxTronShastaRawData, restTxTronShastaSignature), "", restTxTronShastaTxID},
		{"cosmos_no_reply", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), "", restTxCosmosHubHash},

		// A reply that names a hash other than the formula's: the reply's.
		{"sidecar_reply_disagrees", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), `{"hash":"` + restTxWestendAssetHubHash + `"}`, restTxWestendAssetHubHash},
		{"horizon_reply_disagrees", "XLM", "/transactions", restTxStellarForm(restTxStellarMainnetTxEnvelope), restTxHorizonTransaction(restTxStellarMainnetFeeBumpHash), restTxStellarMainnetFeeBumpHash},
		{"horizon_async_reply_disagrees", "XLM", "/transactions_async", restTxStellarForm(restTxStellarMainnetTxEnvelope), `{"tx_status":"PENDING","hash":"` + restTxStellarMainnetFeeBumpHash + `"}`, restTxStellarMainnetFeeBumpHash},
		{"blockfrost_reply_disagrees", "CARDANO", "/tx/submit", restTxHexBytes(t, restTxCardanoMainnetCBOR), `"` + restTxCardanoPreprodHash + `"`, restTxCardanoPreprodHash},
		{"tezos_reply_disagrees", "TEZOS", "/injection/operation", restTxTezosBody(restTxTezosMainnetSigned), `"` + restTxTezosShadownetHash + `"`, restTxTezosShadownetHash},
		{"tron_hex_reply_disagrees", "TRXT", "/wallet/broadcasthex", restTxTronBroadcastHexBody(t, restTxTronShastaRawData, restTxTronShastaSignature), restTxTronReply(restTxTronMainnetTxID), restTxTronMainnetTxID},
		{"cosmos_reply_disagrees", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), restTxCosmosReply(relayEndCosmosHash), relayEndCosmosHash},

		// A reply that names none (a refusal, a reply of another shape): the formula's hash.
		{"horizon_failed_names_none", "XLM", "/transactions", restTxStellarForm(restTxStellarMainnetTxEnvelope), restTxHorizonFailed, restTxStellarMainnetTxHash},
		{"sidecar_refusal_names_none", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), `{"code":400,"error":"Failed to submit transaction.","cause":"1010: Invalid Transaction: Transaction is outdated"}`, restTxPolkadotAssetHubHash},
		{"tezos_bad_checksum_names_none", "TEZOS", "/injection/operation", restTxTezosBody(restTxTezosMainnetSigned), `"` + restTxTezosShadownetHash[:len(restTxTezosShadownetHash)-1] + `x"`, restTxTezosMainnetHash},

		// Horizon's timeout names the transaction it could not confirm, in extras.hash.
		{"horizon_timeout_reply", "XLM", "/transactions", restTxStellarForm(restTxStellarMainnetTxEnvelope), restTxHorizonTimeout(restTxStellarMainnetTxHash), restTxStellarMainnetTxHash},

		// A chain with no formula and no reader names none.
		{"no_formula", "ETH1", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), "", ""},
		// The Sidecar submits #917 left reply-only: the formula's hash with no reply, and the reply's
		// when it names another.
		{"kusama_asset_hub_no_reply", "KUSAMAASSETHUB", "/transaction", restTxSidecarBody(restTxKusamaAssetHubExtrinsic), "", restTxKusamaAssetHubHash},
		{"kusama_asset_hub_reply_disagrees", "KUSAMAASSETHUB", "/transaction", restTxSidecarBody(restTxKusamaAssetHubExtrinsic), `{"hash":"` + restTxPolkadotAssetHubHash + `"}`, restTxPolkadotAssetHubHash},
		{"relay_chain_no_reply", "POLKADOTASSETHUB", "/rc/transaction", restTxSidecarBody(restTxPolkadotExtrinsic), "", restTxPolkadotHash},

		// Ubiquity's /tx/send: the formula's txid with no reply or an error, and the reply's id when
		// it names another.
		{"ubiquity_no_reply", "BTC", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetSegwitTx), "", restTxBitcoinMainnetSegwitTxID},
		{"ubiquity_reply_disagrees", "BTC", "/tx/send", restTxUbiquityBody(restTxBitcoinMainnetSegwitTx), restTxUbiquityReply(restTxBitcoinMainnetLegacyTxID), restTxBitcoinMainnetLegacyTxID},
		{"ubiquity_error_names_none", "BCHT", "/tx/send", restTxUbiquityBody(restTxBitcoinCashTestnetTx), restTxUbiquityError, restTxBitcoinCashTestnetTxID},

		// Celestia's node hashes a blob transaction's inner transaction, and its reply names that hash.
		{"celestia_blob_reply", "CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaWrapped(t, celestiaBlobTxTypeID)), restTxCosmosReply(restTxCosmosHubHash), restTxCosmosHubHash},
		{"celestia_blob_no_reply", "CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaWrapped(t, celestiaBlobTxTypeID)), "", restTxCosmosHubHash},
		{"celestia_plain_no_reply", "CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaMainnetTxBytes), "", restTxCelestiaMainnetHash},
		// An index wrapper names none from the request: the reply's, and with none, none.
		{"celestia_index_wrapper_no_reply", "CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaWrapped(t, celestiaIndexWrapperTypeID)), "", ""},
		// With no tx_bytes the request names none: the reply's.
		{"cosmos_no_tx_bytes", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"tx":{"body":{}},"mode":"BROADCAST_MODE_SYNC"}`, restTxCosmosReply(relayEndCosmosHash), relayEndCosmosHash},

		// java-tron's broadcasttransaction: the formula's txid where the signature proves the claim;
		// a body whose txID is not its raw_data_hex's names none, so only its reply's.
		{"tron_json_no_reply", "TRX", "/wallet/broadcasttransaction", restTxTronMainnetBroadcast(), "", restTxTronMainnetTxID},
		{"tron_json_reply_disagrees", "TRX", "/wallet/broadcasttransaction", restTxTronMainnetBroadcast(), restTxTronReply(restTxTronNileTxID), restTxTronNileTxID},
		{"tron_json_claim_unproved_reply", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawDataJSON, restTxTronMainnetRawData, restTxTronMainnetSignature), restTxTronReply(restTxTronMainnetTxID), restTxTronMainnetTxID},
		{"tron_json_claim_unproved_no_reply", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawDataJSON, restTxTronMainnetRawData, restTxTronMainnetSignature), "", ""},
		{"tron_json_reply_not_a_hash", "TRX", "/wallet/broadcasttransaction", restTxTronMainnetBroadcast(), `{"result":true,"txid":"not a hash"}`, restTxTronMainnetTxID},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, read(t, tc.chainID, tc.url, tc.body, tc.reply).txHash)
		})
	}
}

// The submits' replies, in the shapes their node software writes.
func restTxHorizonTransaction(hash string) string {
	return `{"id":"` + hash + `","paging_token":"282773503367159808","successful":true,"hash":"` + hash + `","ledger":65837340,"fee_charged":"100"}`
}

const restTxHorizonFailed = `{"type":"https://stellar.org/horizon-errors/transaction_failed","title":"Transaction Failed","status":400,` +
	`"extras":{"envelope_xdr":"AAAA","result_codes":{"transaction":"tx_bad_seq"},"result_xdr":"AAAAAAAAAGT////7AAAAAA=="}}`

func restTxHorizonTimeout(hash string) string {
	return `{"type":"https://stellar.org/horizon-errors/transaction_submission_timeout","title":"Transaction Submission Timeout","status":504,` +
		`"detail":"Your transaction submission request has timed out.","extras":{"hash":"` + hash + `","envelope_xdr":"AAAA"}}`
}

func restTxTronReply(txID string) string {
	return `{"result":true,"code":"SUCCESS","message":"","txid":"` + txID + `"}`
}

func restTxCosmosReply(hash string) string {
	return `{"tx_response":{"height":"0","txhash":"` + hash + `","codespace":"","code":0,"data":"","raw_log":""}}`
}

// restTxUbiquityReply is Ubiquity's tx_receipt, and restTxUbiquityError its error, the example its
// OpenAPI gives.
func restTxUbiquityReply(txID string) string {
	return `{"id":"` + txID + `"}`
}

const restTxUbiquityError = `{"type":"bad-request","code":16396,"title":"Bad Request","status":400,"detail":"only single destination transactions currently supported"}`

// Each reply reader names the hash its node's reply carries, in the shapes the node software writes,
// and nothing for a reply that carries none or one of another shape.
func TestRESTReplyTxHash(t *testing.T) {
	cases := []struct {
		name, chainID, path, reply, want string
	}{
		{"sidecar", "POLKADOTASSETHUB", "/transaction", `{"hash":"` + restTxPolkadotAssetHubHash + `"}`, restTxPolkadotAssetHubHash},
		{"sidecar_relay_chain", "POLKADOTASSETHUB", "/rc/transaction", `{"hash":"` + restTxPolkadotAssetHubHash + `"}`, restTxPolkadotAssetHubHash},
		// The same hash in upper-case hex: read, and written in lowercase as Sidecar writes it.
		{"sidecar_upper_case", "POLKADOTASSETHUB", "/transaction", `{"hash":"0x` + strings.ToUpper(restTxPolkadotAssetHubHash[2:]) + `"}`, restTxPolkadotAssetHubHash},
		{"sidecar_no_0x", "POLKADOTASSETHUB", "/transaction", `{"hash":"` + restTxPolkadotAssetHubHash[2:] + `"}`, ""},
		{"sidecar_short", "POLKADOTASSETHUB", "/transaction", `{"hash":"0x00"}`, ""},
		{"sidecar_error", "POLKADOTASSETHUB", "/transaction", `{"code":400,"error":"Failed to parse transaction."}`, ""},
		{"horizon_transaction", "XLM", "/transactions", restTxHorizonTransaction(restTxStellarMainnetTxHash), restTxStellarMainnetTxHash},
		{"horizon_async", "XLMT", "/transactions_async", `{"tx_status":"DUPLICATE","hash":"` + restTxStellarTestnetTxHash + `"}`, restTxStellarTestnetTxHash},
		{"horizon_timeout", "XLM", "/transactions", restTxHorizonTimeout(restTxStellarMainnetTxHash), restTxStellarMainnetTxHash},
		{"horizon_failed", "XLM", "/transactions", restTxHorizonFailed, ""},
		{"blockfrost", "CARDANO", "/tx/submit", `"` + restTxCardanoMainnetHash + `"`, restTxCardanoMainnetHash},
		{"blockfrost_error", "CARDANOT", "/tx/submit", `{"status_code":400,"error":"Bad Request","message":"transaction submit error"}`, ""},
		{"blockfrost_short", "CARDANO", "/tx/submit", `"00"`, ""},
		{"tezos", "TEZOS", "/injection/operation", `"` + restTxTezosMainnetHash + `"`, restTxTezosMainnetHash},
		{"tezos_error", "TEZOST", "/injection/operation", `[{"kind":"temporary","id":"failure","msg":"Error while applying operation"}]`, ""},
		{"tezos_block_hash_prefix", "TEZOS", "/injection/operation", `"BLockGenesisGenesisGenesisGenesisGenesisf79b5d1CoW2"`, ""},
		{"tron", "TRX", "/wallet/broadcasttransaction", restTxTronReply(restTxTronMainnetTxID), restTxTronMainnetTxID},
		{"tron_hex", "TRXN", "/wallet/broadcasthex", restTxTronReply(restTxTronNileTxID), restTxTronNileTxID},
		// java-tron adds the txid to every broadcast reply, a refusal's too.
		{"tron_refusal", "TRX", "/wallet/broadcasttransaction", restTxTronRefusal(restTxTronMainnetTxID), restTxTronMainnetTxID},
		// A body java-tron could not read is answered by Util.processError, with no txid.
		{"tron_exception", "TRX", "/wallet/broadcasttransaction", `{"Error":"class com.alibaba.fastjson.JSONException : syntax error, pos 1"}`, ""},
		{"ubiquity", "BTC", "/tx/send", restTxUbiquityReply(restTxBitcoinMainnetSegwitTxID), restTxBitcoinMainnetSegwitTxID},
		{"ubiquity_upper_case", "BCH", "/tx/send", restTxUbiquityReply(strings.ToUpper(restTxBitcoinCashMainnetTxID)), restTxBitcoinCashMainnetTxID},
		{"ubiquity_error", "BTCT4", "/tx/send", restTxUbiquityError, ""},
		{"ubiquity_short", "BTC", "/tx/send", `{"id":"00"}`, ""},
		{"ubiquity_0x", "BTC", "/tx/send", restTxUbiquityReply("0x" + restTxBitcoinMainnetSegwitTxID), ""},
		// A chain or path with no reader names none, whatever its reply.
		{"no_reader", "ETH1", "/transaction", `{"hash":"` + restTxPolkadotAssetHubHash + `"}`, ""},
		{"ubiquity_unchecked_chain", "DOGE", "/tx/send", restTxUbiquityReply(restTxBitcoinMainnetSegwitTxID), ""},
		{"cosmos_is_relay_ends", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosReply(restTxCosmosHubHash), ""},
		{"empty", "TRX", "/wallet/broadcasttransaction", ``, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, restReplyTxHash(tc.chainID, tc.path, []byte(tc.reply)))
		})
	}
}

// writeTxHash, the hash a write's stated verdict names, reads a REST submit as relay_end does: the
// hash the node's reply the client gets names, when it names one (a rejected write's best-ranked
// reply), and otherwise the chain's formula. With no node reply (the router's own unknown or not-sent
// reply) it is the formula's. A JSON-RPC write keeps its formula, whatever its reply.
func TestWriteTxHash_REST(t *testing.T) {
	cases := []struct {
		name, chainID, url, body, reply, want string
	}{
		{"sidecar_no_reply", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), "", restTxPolkadotAssetHubHash},
		{"horizon_no_reply", "XLM", "/transactions", restTxStellarForm(restTxStellarMainnetFeeBumpEnvelope), "", restTxStellarMainnetFeeBumpHash},
		{"no_formula", "ETH1", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), "", ""},
		// A rejected write's reply that names another hash than the formula's: the reply's.
		{
			"tron_rejected_reply_names_hash", "TRXT", "/wallet/broadcasthex", restTxTronBroadcastHexBody(t, restTxTronShastaRawData, restTxTronShastaSignature),
			restTxTronRefusal(restTxTronMainnetTxID), restTxTronMainnetTxID,
		},
		{
			"horizon_async_error_names_hash", "XLM", "/transactions_async", restTxStellarForm(restTxStellarMainnetTxEnvelope),
			`{"tx_status":"ERROR","hash":"` + restTxStellarMainnetFeeBumpHash + `","error_result_xdr":"AAAAAAAAAGT////7AAAAAA=="}`, restTxStellarMainnetFeeBumpHash,
		},
		{
			"cosmos_refused_names_hash", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes),
			`{"tx_response":{"height":"0","txhash":"` + relayEndCosmosHash + `","codespace":"sdk","code":5,"raw_log":"insufficient funds"}}`, relayEndCosmosHash,
		},
		// A rejected write's reply that names none: the formula's.
		{"horizon_failed_names_none", "XLM", "/transactions", restTxStellarForm(restTxStellarMainnetTxEnvelope), restTxHorizonFailed, restTxStellarMainnetTxHash},
		// A broadcasttransaction body whose claim no signature proves names the reply's hash, and
		// nothing without one; one whose claim the signature proves names the formula's.
		{
			"tron_json_rejected", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawDataJSON, restTxTronMainnetRawData, restTxTronMainnetSignature),
			restTxTronRefusal(restTxTronMainnetTxID), restTxTronMainnetTxID,
		},
		{"tron_json_claim_unproved_no_reply", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawDataJSON, restTxTronMainnetRawData, restTxTronMainnetSignature), "", ""},
		{"tron_json_no_reply", "TRX", "/wallet/broadcasttransaction", restTxTronMainnetBroadcast(), "", restTxTronMainnetTxID},
		{"ubiquity_no_reply", "BTCT4", "/tx/send", restTxUbiquityBody(restTxBitcoinTestnet4SegwitTx), "", restTxBitcoinTestnet4SegwitTxID},
		{"ubiquity_rejected_names_none", "BTCT4", "/tx/send", restTxUbiquityBody(restTxBitcoinTestnet4SegwitTx), restTxUbiquityError, restTxBitcoinTestnet4SegwitTxID},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newRelayEndServer(t, tc.chainID, spectypes.APIInterfaceRest, restTxParser(t, tc.chainID))
			protocolMessage, err := server.ParseRelay(context.Background(), tc.url, tc.body, http.MethodPost, relayEndNoCustomerID, "", nil)
			require.NoError(t, err)
			var reply []byte
			if tc.reply != "" {
				reply = []byte(tc.reply)
			}
			require.Equal(t, tc.want, server.writeTxHash(protocolMessage, reply))
		})
	}

	t.Run("jsonrpc_keeps_its_formula", func(t *testing.T) {
		signed := rywGethVectors[4]
		server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t))
		protocolMessage, err := server.ParseRelay(context.Background(), "", rywSendRawTx(signed.raw), http.MethodPost, relayEndNoCustomerID, "", nil)
		require.NoError(t, err)
		other := `{"jsonrpc":"2.0","id":1,"result":"` + restTxPolkadotAssetHubHash + `"}`
		require.Equal(t, signed.hash, server.writeTxHash(protocolMessage, []byte(other)))
	})
}

// restTxTronRefusal is java-tron's reply to a broadcast it refused: GrpcAPI.Return's code and message,
// and the txid BroadcastServlet adds to every reply.
func restTxTronRefusal(txID string) string {
	return `{"code":"SIGERROR","message":"76616c6964617465207369676e6174757265206572726f72","txid":"` + txID + `"}`
}

// The Substrate residual: bytes inside the extrinsic's stated length past its call. Sidecar decodes the
// call and drops them when it encodes the extrinsic again, so the node's hash is the extrinsic's
// without them; the formula, which cannot find where the call ends without the chain's metadata,
// hashes them. Only a malformed encoder writes such a body, no SDK does, and Polkadot Asset Hub is
// where the hash matters most, so the formula stays. The hash it names then is pinned here, not
// hidden: it is not the node's. Sidecar's reply, which names the node's own hash, wins in relay_end
// and in a rejected verdict.
func TestRESTWriteTxHash_SubstrateBytesPastTheCallAreAKnownResidual(t *testing.T) {
	raw, err := hex.DecodeString(strings.TrimPrefix(restTxPolkadotAssetHubExtrinsic, "0x"))
	require.NoError(t, err)
	length, prefix, ok := scaleCompactLength(raw)
	require.True(t, ok)
	require.Equal(t, 2, prefix, "the case under test: a two-byte prefix, so one more byte keeps its mode")
	padded := binary.LittleEndian.AppendUint16(nil, uint16(length+1)<<2|1)
	padded = append(append(padded, raw[prefix:]...), 0x00)
	paddedHex := "0x" + hex.EncodeToString(padded)

	hash, ok := restWriteTxHash("POLKADOTASSETHUB", "/transaction", []byte(restTxSidecarBody(paddedHex)))
	require.True(t, ok, "the formula cannot see the byte past the call")
	formulaOfPadded := blake2b.Sum256(padded)
	require.Equal(t, "0x"+hex.EncodeToString(formulaOfPadded[:]), hash, "the known wrong hash: the padded bytes'")
	require.NotEqual(t, restTxPolkadotAssetHubHash, hash, "not the hash of the extrinsic Sidecar submits")

	// Sidecar's reply names the node's own hash, and it wins.
	server := newRelayEndServer(t, "POLKADOTASSETHUB", spectypes.APIInterfaceRest, restTxParser(t, "POLKADOTASSETHUB"))
	protocolMessage, err := server.ParseRelay(context.Background(), "/transaction", restTxSidecarBody(paddedHex), http.MethodPost, relayEndNoCustomerID, "", nil)
	require.NoError(t, err)
	require.Equal(t, restTxPolkadotAssetHubHash, server.writeTxHash(protocolMessage, []byte(`{"hash":"`+restTxPolkadotAssetHubHash+`"}`)))
}

// The second Substrate residual: a compact integer inside the extrinsic written longer than it needs.
// polkadot.js's compact decoder does not ask for the shortest form, so Sidecar submits the extrinsic
// with it written short, and the node's hash is that extrinsic's; the formula, which reads only the
// length prefix without the chain's metadata, hashes the long bytes. Here the real Polkadot Asset Hub
// extrinsic's nonce, 19 in one byte, is written in two, its signature unchanged: an encoder that
// signed one encoding and sent another. No SDK does, and the formula stays. The hash it names then is
// pinned here: it is not the node's, and Sidecar's reply wins.
func TestRESTWriteTxHash_SubstrateCompactWrittenLongIsAKnownResidual(t *testing.T) {
	raw, err := hex.DecodeString(strings.TrimPrefix(restTxPolkadotAssetHubExtrinsic, "0x"))
	require.NoError(t, err)
	length, prefix, ok := scaleCompactLength(raw)
	require.True(t, ok)
	require.Equal(t, 2, prefix, "the case under test: a two-byte prefix, so one more byte keeps its mode")
	// A signed extrinsic, version 4: the version byte, MultiAddress::Id and its 32 bytes, a 64-byte
	// MultiSignature, a mortal era of two bytes, then the nonce.
	body := raw[prefix:]
	require.Equal(t, byte(0x84), body[0], "a signed version-4 extrinsic")
	require.Equal(t, byte(0x00), body[1], "MultiAddress::Id")
	require.Contains(t, []byte{0x00, 0x01}, body[34], "an Ed25519 or Sr25519 signature, 64 bytes")
	require.NotEqual(t, byte(0x00), body[99], "a mortal era, two bytes")
	nonceAt := 101
	require.Equal(t, byte(19<<2), body[nonceAt], "the nonce, 19, in the compact's one-byte form")

	long := binary.LittleEndian.AppendUint16(nil, uint16(length+1)<<2|1)
	long = append(long, body[:nonceAt]...)
	long = binary.LittleEndian.AppendUint16(long, 19<<2|1) // the same 19, in the two-byte form
	long = append(long, body[nonceAt+1:]...)
	longHex := "0x" + hex.EncodeToString(long)

	hash, ok := restWriteTxHash("POLKADOTASSETHUB", "/transaction", []byte(restTxSidecarBody(longHex)))
	require.True(t, ok, "the formula cannot see the nonce written long")
	formulaOfLong := blake2b.Sum256(long)
	require.Equal(t, "0x"+hex.EncodeToString(formulaOfLong[:]), hash, "the known wrong hash: the long bytes'")
	require.NotEqual(t, restTxPolkadotAssetHubHash, hash, "not the hash of the extrinsic Sidecar submits")

	// Sidecar's reply names the node's own hash, and it wins.
	server := newRelayEndServer(t, "POLKADOTASSETHUB", spectypes.APIInterfaceRest, restTxParser(t, "POLKADOTASSETHUB"))
	protocolMessage, err := server.ParseRelay(context.Background(), "/transaction", restTxSidecarBody(longHex), http.MethodPost, relayEndNoCustomerID, "", nil)
	require.NoError(t, err)
	require.Equal(t, restTxPolkadotAssetHubHash, server.writeTxHash(protocolMessage, []byte(`{"hash":"`+restTxPolkadotAssetHubHash+`"}`)))
}

// The Tron residual: a broadcasttransaction body whose raw_data JSON is another transaction than its
// raw_data_hex, with the signature of raw_data_hex. java-tron builds the transaction from the JSON, so
// its ID is the JSON's raw_data's; the formula, which cannot build that without java-tron's JSON format,
// names the claim the signature proves. Here the real mainnet transfer's JSON says amount 2 where its
// raw_data_hex and signature say 1. java-tron runs it only if the account first listed, on its own
// permission, the address the signature recovers to over the JSON's ID: an account that deliberately
// does so misleads only itself. It is accepted as the Substrate residuals are (owner sign-off, 9 Dec),
// and the hash it names then is pinned here, not hidden: it is not java-tron's. java-tron's reply,
// whose txid names its own ID, wins in relay_end and in a rejected verdict.
func TestRESTWriteTxHash_TronJSONSignedForAnotherRawDataIsAKnownResidual(t *testing.T) {
	require.Equal(t, 1, strings.Count(restTxTronMainnetRawDataJSON, `"amount":1}`), "the case under test: the transfer's amount, 1, in the JSON")
	require.True(t, strings.HasSuffix(restTxTronMainnetRawData, "1801"), "the case under test: the amount, 1, last in raw_data_hex")
	otherJSON := strings.Replace(restTxTronMainnetRawDataJSON, `"amount":1}`, `"amount":2}`, 1)
	// The raw_data java-tron builds from that JSON: the same protobuf with the amount, field 3, 2.
	javaTronRaw, err := hex.DecodeString(strings.TrimSuffix(restTxTronMainnetRawData, "1801") + "1802")
	require.NoError(t, err)
	javaTronHash := sha256.Sum256(javaTronRaw)
	javaTronTxID := hex.EncodeToString(javaTronHash[:])
	body := `{"visible":false,"raw_data":` + otherJSON + `,"raw_data_hex":"` + restTxTronMainnetRawData + `","signature":["` + restTxTronMainnetSignature + `"]}`

	hash, ok := restWriteTxHash("TRX", "/wallet/broadcasttransaction", []byte(body))
	require.True(t, ok, "the formula cannot build raw_data from the JSON")
	require.Equal(t, restTxTronMainnetTxID, hash, "the known wrong hash: raw_data_hex's, the one the signature proves")
	require.NotEqual(t, javaTronTxID, hash, "not the ID of the transaction java-tron builds")

	// Over java-tron's ID the signature gives another address than the owner's: the one the account
	// would have to list on its own permission for java-tron to run the transaction.
	signature, err := hex.DecodeString(restTxTronMainnetSignature)
	require.NoError(t, err)
	planted, ok := recoverSender(javaTronHash[:], big.NewInt(int64(signature[64])), new(big.Int).SetBytes(signature[:32]), new(big.Int).SetBytes(signature[32:64]))
	require.True(t, ok)
	require.NotEqual(t, "0x"+strings.TrimPrefix("41ed6edf8c2c177b62c0873d754e2fdc554698016e", "41"), planted, "not the owner's address")

	// java-tron's reply names its own ID, and it wins.
	server := newRelayEndServer(t, "TRX", spectypes.APIInterfaceRest, restTxParser(t, "TRX"))
	protocolMessage, err := server.ParseRelay(context.Background(), "/wallet/broadcasttransaction", body, http.MethodPost, relayEndNoCustomerID, "", nil)
	require.NoError(t, err)
	require.Equal(t, javaTronTxID, server.writeTxHash(protocolMessage, []byte(restTxTronReply(javaTronTxID))))
	require.Equal(t, restTxTronMainnetTxID, server.writeTxHash(protocolMessage, nil), "with no reply, the formula's")
}

// An owner_address of another length than an address's names no hash, and is not decoded: the real
// mainnet transfer names its hash with its owner in base58check (visible true) and in hex, and its
// owner is decoded; with the owner one character shorter or longer in base58check, or one byte in
// hex, it names none, and that text is never decoded.
func TestRESTWriteTxHash_TronOwnerAddressIsReadOnlyAtAnAddressLength(t *testing.T) {
	var read []string
	readBase58, readHex := tronOwnerBase58Decode, tronOwnerHexDecode
	t.Cleanup(func() { tronOwnerBase58Decode, tronOwnerHexDecode = readBase58, readHex })
	tronOwnerBase58Decode = func(text string) ([]byte, error) {
		read = append(read, text)
		return readBase58(text)
	}
	tronOwnerHexDecode = func(text string) ([]byte, error) {
		read = append(read, text)
		return readHex(text)
	}

	const base58Owner, hexOwner = "TXcdy8VnfkXMwfthTCqnrsTMsjjSnPESNc", "41ed6edf8c2c177b62c0873d754e2fdc554698016e"
	require.Len(t, base58Owner, tronBase58AddressLength, "the case under test: an address in base58check")
	require.Len(t, hexOwner, tronHexAddressLength, "the case under test: an address in hex")
	tail := `,"raw_data_hex":"` + restTxTronMainnetRawData + `","signature":["` + restTxTronMainnetSignature + `"]}`
	for _, c := range []struct {
		name, body, owner string
		others            []string
	}{
		{"base58check", `{"visible":true,"raw_data":` + restTxTronMainnetVisibleRawDataJSON + tail, base58Owner, []string{base58Owner[:len(base58Owner)-1], base58Owner + "z"}},
		{"hex", `{"raw_data":` + restTxTronMainnetRawDataJSON + tail, hexOwner, []string{hexOwner[:len(hexOwner)-2], hexOwner + "00"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			read = nil
			hash, ok := restWriteTxHash("TRX", "/wallet/broadcasttransaction", []byte(c.body))
			require.True(t, ok, "the case under test: the real owner names the hash")
			require.Equal(t, restTxTronMainnetTxID, hash)
			require.Contains(t, read, c.owner, "the case under test: the owner is decoded")

			for _, other := range c.others {
				otherBody := strings.Replace(c.body, `"owner_address":"`+c.owner+`"`, `"owner_address":"`+other+`"`, 1)
				require.NotEqual(t, c.body, otherBody)
				read = nil
				hash, ok := restWriteTxHash("TRX", "/wallet/broadcasttransaction", []byte(otherBody))
				require.False(t, ok, "an owner of %d characters", len(other))
				require.Empty(t, hash)
				require.NotContains(t, read, other, "an owner of %d characters is not decoded", len(other))
			}
		})
	}
}

// TestRESTWriteTxFormulasAreLavaSpecsWrites checks the REST submits that name a hash against
// lava-specs:
//   - every chain and path restWriteSubmits names, and every chain in cosmosRESTChains or
//     celestiaRESTChains with Cosmos SDK's broadcast path, is a REST POST the chain's spec, with what
//     it imports, marks a write. A reader on a path the chain does not send as a write is never used,
//     and a chain ID that drifted names nothing;
//   - every chain whose spec lists the broadcast path is in cosmosRESTChains or celestiaRESTChains,
//     so a Cosmos chain lava-specs adds fails here until someone checks how its node hashes a
//     transaction.
//
// LAVA_SPECS_DIR names a lava-specs checkout, as for the other lava-specs checks
// (TestEveryLavaSpecHasAChainFamily); the lava-specs chain families workflow sets it. Without it the
// test skips, as it does in the required unit-tests.
func TestRESTWriteTxFormulasAreLavaSpecsWrites(t *testing.T) {
	dir := os.Getenv("LAVA_SPECS_DIR")
	if dir == "" {
		require.Empty(t, os.Getenv("LAVA_SPECS_REQUIRED"), "LAVA_SPECS_DIR is unset: the lava-specs chain families workflow checks lava-specs out for this test")
		t.Skip("LAVA_SPECS_DIR is unset; point it at a lava-specs checkout to check its specs")
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	require.NoError(t, err)
	catalog := map[string]spectypes.Spec{}
	for _, file := range files {
		specs, err := keeper.GetAllSpecsFromFile(file)
		if err != nil {
			t.Logf("skipped, as the router skips it: %v", err)
			continue
		}
		maps.Copy(catalog, specs)
	}
	require.NotEmpty(t, catalog, "no spec found in %s", dir)
	expanded := func(chainID string) (*spectypes.Spec, error) {
		return keeper.ExpandSpecWithDependencies(catalog, chainID)
	}

	var notWrites []string
	written := map[string][]string{}
	for chainID, submits := range restWriteSubmits {
		written[chainID] = slices.Collect(maps.Keys(submits))
	}
	for chainID := range cosmosRESTChains {
		written[chainID] = append(written[chainID], cosmosRESTSubmitPath)
	}
	for chainID := range celestiaRESTChains {
		written[chainID] = append(written[chainID], cosmosRESTSubmitPath)
	}
	for _, chainID := range slices.Sorted(maps.Keys(written)) {
		spec, err := expanded(chainID)
		if err != nil {
			notWrites = append(notWrites, fmt.Sprintf("%s: %v", chainID, err))
			continue
		}
		for _, path := range slices.Sorted(slices.Values(written[chainID])) {
			if listed, write := restSpecLists(spec, path); !listed || !write {
				notWrites = append(notWrites, chainID+" POST "+path)
			}
		}
	}
	assert.Empty(t, notWrites, "these chains and paths name a hash, and lava-specs has no such REST write: fix the chain ID or the path")

	var unchecked, both []string
	for _, chainID := range slices.Sorted(maps.Keys(catalog)) {
		spec, err := expanded(chainID)
		if err != nil {
			continue // the router does not load it either
		}
		if listed, _ := restSpecLists(spec, cosmosRESTSubmitPath); !listed {
			continue
		}
		_, checked := cosmosRESTChains[chainID]
		_, celestia := celestiaRESTChains[chainID]
		switch {
		case checked && celestia:
			both = append(both, chainID)
		case !checked && !celestia:
			unchecked = append(unchecked, chainID)
		}
	}
	assert.Empty(t, unchecked, "these chains serve Cosmos SDK's broadcast path and no one has checked how their node hashes a "+
		"transaction: check it, then list each in cosmosRESTChains (SHA-256 of the bytes), celestiaRESTChains, or a list of its own")
	assert.Empty(t, both, "these chains are in both cosmosRESTChains and celestiaRESTChains")
}

// cosmosVector is one entry of testdata/rest_tx_hash/cosmos_vectors.json: a real transaction of the
// chain's network (its spec's chain ID), from tx_search on a public node, and the hash the node gave
// it.
type cosmosVector struct {
	Chain   string `json:"chain"`
	Network string `json:"network"`
	Source  string `json:"source"`
	Height  int64  `json:"height"`
	Hash    string `json:"hash"`
	TxBytes string `json:"tx_bytes"`
}

// Each Cosmos chain with a public node of its network gives a real transaction of that network the
// hash its node gave it, through the broadcast path's formula. Each vector's chain is one the formula
// covers, and no chain has two.
func TestRESTWriteTxHash_CosmosChains(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "rest_tx_hash", "cosmos_vectors.json"))
	require.NoError(t, err)
	var vectors []cosmosVector
	require.NoError(t, json.Unmarshal(raw, &vectors))
	require.Len(t, vectors, 22, "the comment on cosmosRESTChains counts them")
	seen := map[string]bool{}
	for _, vector := range vectors {
		t.Run(vector.Chain, func(t *testing.T) {
			require.False(t, seen[vector.Chain], "one vector per chain")
			seen[vector.Chain] = true
			_, listed := cosmosRESTChains[vector.Chain]
			require.True(t, listed, "a chain the formula covers")
			hash, ok := restWriteTxHash(vector.Chain, cosmosRESTSubmitPath, []byte(restTxCosmosBody(vector.TxBytes)))
			require.True(t, ok)
			require.Equal(t, vector.Hash, hash, "%s block %d, from %s", vector.Network, vector.Height, vector.Source)
		})
	}
}

// A Bitcoin txid hashes no witness: the same transaction written with a witness and without one has
// one txid. Every byte the witness adds (the marker, the flag, the stacks) is left out of it.
func TestRESTWriteTxHash_BitcoinTxIDHashesNoWitness(t *testing.T) {
	legacy, ok := restWriteTxHash("BTC", "/tx/send", []byte(restTxUbiquityBody(restTxBitcoinSynthetic(""))))
	require.True(t, ok)
	for _, witness := range []string{"0100", "02" + "02aabb" + "00", "01fd0001" + strings.Repeat("cc", 256)} {
		segwit, ok := restWriteTxHash("BTC", "/tx/send", []byte(restTxUbiquityBody(restTxBitcoinSynthetic(witness))))
		require.True(t, ok, witness)
		require.Equal(t, legacy, segwit, witness)
	}
	// Bitcoin Cash reads the legacy transaction alike, and no segwit one.
	cash, ok := restWriteTxHash("BCH", "/tx/send", []byte(restTxUbiquityBody(restTxBitcoinSynthetic(""))))
	require.True(t, ok)
	require.Equal(t, legacy, cash)
	_, ok = restWriteTxHash("BCH", "/tx/send", []byte(restTxUbiquityBody(restTxBitcoinSynthetic("0100"))))
	require.False(t, ok)
}

// restSpecLists reports whether spec lists path as an enabled REST POST, and whether it marks it a
// write.
func restSpecLists(spec *spectypes.Spec, path string) (listed, write bool) {
	for _, collection := range spec.ApiCollections {
		data := collection.CollectionData
		if !collection.Enabled || data.ApiInterface != spectypes.APIInterfaceRest || data.Type != http.MethodPost {
			continue
		}
		for _, api := range collection.Apis {
			if api.Name == path && api.Enabled {
				listed = true
				write = write || api.Category.Stateful == keeper.StatefulAllProviders
			}
		}
	}
	return listed, write
}
