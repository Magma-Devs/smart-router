package rpcsmartrouter

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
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
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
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
// JSON. java-tron builds the transaction from raw_data, so txID and raw_data_hex are the client's
// claims.
func restTxTronBroadcastBody(txID, rawData, signature string) string {
	return `{"visible":false,"txID":"` + txID + `","raw_data_hex":"` + rawData + `","signature":["` + signature + `"]}`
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
		{"BTC", "/tx/send", `{"rawTx":"0100"}`},
		{"POLKADOTASSETHUB", "/transaction/dry-run", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic)},
		// A relay chain extrinsic: no relay chain vector checked the formula.
		{"POLKADOTASSETHUB", "/rc/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic)},
		// The same Sidecar submit with no real vector of the chain's own.
		{"POLKADOT", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic)},
		{"POLKADOTT", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic)},
		{"KUSAMAASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic)},
		{"POLKADOTASSETHUBP", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic)},
		{"POLYMESHT", "/transaction", restTxSidecarBody(restTxPolymeshExtrinsic)},
		// A chain serving the broadcast path whose node no one checked, and Celestia's, which hashes
		// some transactions otherwise (cosmosRESTExcluded).
		{"NEWCOSMOSCHAIN", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes)},
		{"CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes)},
		{"CELESTIATM", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes)},
		// java-tron builds the transaction from raw_data in JSON: the body's raw_data_hex and txID
		// are claims, so they name nothing (relay_end reads the reply's txid instead).
		{"TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronMainnetTxID, restTxTronMainnetRawData, restTxTronMainnetSignature)},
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
	v0Envelope := append([]byte{0, 0, 0, 0}, stellarEnvelope[4:]...)
	badSignatureSize := append([]byte{}, stellarEnvelope...)
	badSignatureSize[len(badSignatureSize)-64-4+3] = 65 // the last signature's length, over 64
	lastFourZero := append([]byte{}, stellarEnvelope...)
	copy(lastFourZero[len(lastFourZero)-4:], []byte{0, 0, 0, 0})
	cardano := restTxHexBytes(t, restTxCardanoMainnetCBOR)
	require.True(t, strings.HasSuffix(cardano, "\xf5\xf6"), "the case under test: the validity flag, then no auxiliary data")
	cardanoBreaks := strings.TrimSuffix(cardano, "\xf5\xf6") + "\xff\xff\xf6"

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
		{"stellar_v0_envelope", "XLM", "/transactions", restTxStellarForm(base64.StdEncoding.EncodeToString(v0Envelope))},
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
		{"COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), true},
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
      {"name": "/injection/operation", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}}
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
		// The same Sidecar submit with no formula of its own: only its reply's hash.
		{"sidecar_reply_only", "KUSAMAASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), `{"hash":"` + restTxPolkadotAssetHubHash + `"}`, restTxPolkadotAssetHubHash},
		{"sidecar_reply_only_no_reply", "KUSAMAASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), "", ""},

		// Celestia's node hashes a blob transaction's inner transaction, and its reply names that
		// hash: the request names none, so the reply's stands, and with no reply there is none.
		{"celestia_blob_reply", "CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaWrapped(t, celestiaBlobTxTypeID)), restTxCosmosReply(restTxCosmosHubHash), restTxCosmosHubHash},
		{"celestia_blob_no_reply", "CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCelestiaWrapped(t, celestiaBlobTxTypeID)), "", ""},
		// Celestia is excluded: not even a plain transaction gets the request's hash.
		{"celestia_plain_no_reply", "CELESTIA", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), "", ""},
		// With no tx_bytes the request names none: the reply's.
		{"cosmos_no_tx_bytes", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"tx":{"body":{}},"mode":"BROADCAST_MODE_SYNC"}`, restTxCosmosReply(relayEndCosmosHash), relayEndCosmosHash},

		// java-tron's broadcasttransaction has no formula: the txid its reply carries names the
		// transaction java-tron built; with no reply, or one that names no hash, there is none.
		{"tron_json_reply", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawData, restTxTronMainnetSignature), restTxTronReply(restTxTronMainnetTxID), restTxTronMainnetTxID},
		{"tron_json_no_reply", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawData, restTxTronMainnetSignature), "", ""},
		{"tron_json_reply_not_a_hash", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawData, restTxTronMainnetSignature), `{"result":true,"txid":"not a hash"}`, ""},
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
		// A chain or path with no reader names none, whatever its reply.
		{"no_reader", "ETH1", "/transaction", `{"hash":"` + restTxPolkadotAssetHubHash + `"}`, ""},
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
		// The reply-only submit names the reply's hash, and nothing without one.
		{
			"tron_json_rejected", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawData, restTxTronMainnetSignature),
			restTxTronRefusal(restTxTronMainnetTxID), restTxTronMainnetTxID,
		},
		{"tron_json_no_reply", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawData, restTxTronMainnetSignature), "", ""},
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

// restTxSubstratePastTheCallHex is the real Polkadot Asset Hub extrinsic with one byte added inside its
// stated length, past its call: the first Substrate residual. Sidecar drops the byte when it encodes the
// extrinsic again, so the node's hash is restTxPolkadotAssetHubHash, while the formula hashes the byte.
func restTxSubstratePastTheCallHex(t *testing.T) string {
	t.Helper()
	raw, err := hex.DecodeString(strings.TrimPrefix(restTxPolkadotAssetHubExtrinsic, "0x"))
	require.NoError(t, err)
	length, prefix, ok := scaleCompactLength(raw)
	require.True(t, ok)
	require.Equal(t, 2, prefix, "the case under test: a two-byte prefix, so one more byte keeps its mode")
	padded := binary.LittleEndian.AppendUint16(nil, uint16(length+1)<<2|1)
	padded = append(append(padded, raw[prefix:]...), 0x00)
	return "0x" + hex.EncodeToString(padded)
}

// A REST write no copy served is named by the hash one of its copies' answers names, ahead of its
// chain's formula (MAG-5257). Horizon answers a submit it timed out on with a 504 problem whose
// extras.hash names the transaction; the router reads the write as one that may have run, so the
// relay ends in an error and the client gets no node reply. Each case goes through a real relay to
// relay_end (buildRelayEnd), not through readTransaction alone.
func TestRelayEnd_AFailedRESTWriteIsNamedByItsCopiesAnswer(t *testing.T) {
	rand.InitRandomSeed()
	stellarEnvelope, err := base64.StdEncoding.DecodeString(restTxStellarMainnetTxEnvelope)
	require.NoError(t, err)
	v0Envelope := base64.StdEncoding.EncodeToString(append([]byte{0, 0, 0, 0}, stellarEnvelope[4:]...))
	_, hasFormula := restWriteTxHash("XLM", "/transactions", []byte(restTxStellarForm(v0Envelope)))
	require.False(t, hasFormula, "the case under test: a v0 envelope has no formula")
	formula, hasFormula := restWriteTxHash("XLM", "/transactions", []byte(restTxStellarForm(restTxStellarMainnetTxEnvelope)))
	require.True(t, hasFormula)
	require.Equal(t, restTxStellarMainnetTxHash, formula)
	page := relayEndReply(http.StatusServiceUnavailable, `<html><body>503 Service Unavailable</body></html>`, 0)

	cases := []struct {
		name  string
		body  string
		nodes []relayEndNode
		want  string // "" when the event names no transaction
	}{
		{
			// Another hash than the formula's, so the event shows which one it read.
			name:  "a_timeout_problem_names_its_hash_over_the_formula",
			body:  restTxStellarForm(restTxStellarMainnetTxEnvelope),
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusGatewayTimeout, restTxHorizonTimeout(restTxStellarMainnetFeeBumpHash), 0)}},
			want:  restTxStellarMainnetFeeBumpHash,
		},
		{
			name:  "a_timeout_problem_names_a_v0_envelope_no_formula_reads",
			body:  restTxStellarForm(v0Envelope),
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusGatewayTimeout, restTxHorizonTimeout(restTxStellarMainnetTxHash), 0)}},
			want:  restTxStellarMainnetTxHash,
		},
		{
			// The other copy's page names nothing; the timeout problem does.
			name:  "the_copy_whose_answer_names_it",
			body:  restTxStellarForm(v0Envelope),
			nodes: []relayEndNode{{"node-a", page}, {"node-b", relayEndReply(http.StatusGatewayTimeout, restTxHorizonTimeout(restTxStellarMainnetTxHash), 0)}},
			want:  restTxStellarMainnetTxHash,
		},
		{
			// No copy's answer names one (a gateway's page), so the formula names it, as before.
			name:  "answers_that_name_none_leave_the_formula",
			body:  restTxStellarForm(restTxStellarMainnetTxEnvelope),
			nodes: []relayEndNode{{"node-a", page}, {"node-b", page}},
			want:  restTxStellarMainnetTxHash,
		},
		{
			// The problem echoes the envelope it was sent; an echo is never read as the hash.
			name: "an_echoed_envelope_names_nothing",
			body: restTxStellarForm(v0Envelope),
			nodes: []relayEndNode{{"node-a", relayEndReply(http.StatusGatewayTimeout,
				`{"type":"https://stellar.org/horizon-errors/transaction_submission_timeout","status":504,"extras":{"envelope_xdr":"`+v0Envelope+`"}}`, 0)}},
			want: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			read := captureRelayEnds(t)
			server := newRelayEndServer(t, "XLM", spectypes.APIInterfaceRest, restTxParser(t, "XLM"), tc.nodes...)
			guid := relayEndCaseGUID(tc.name)
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
			defer cancel()
			_, err := server.SendRelay(ctx, "/transactions", tc.body, http.MethodPost, relayEndNoCustomerID, "", nil, nil)
			require.Error(t, err, "the case under test: no copy served the write")
			var event map[string]any
			require.NoError(t, json.Unmarshal([]byte(onlyRelayEnd(t, read(), guid)), &event))
			require.NotEqual(t, "ok", event["outcome"])
			require.NotContains(t, event, "reply_bytes", "the event's reply fields still describe the client's reply: none")
			if tc.want == "" {
				require.NotContains(t, event, "tx_hash")
				return
			}
			require.Equal(t, tc.want, event["tx_hash"])
		})
	}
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

// TestRESTWriteTxFormulasAreLavaSpecsWrites checks the REST submits that name a hash against
// lava-specs:
//   - every chain and path restWriteSubmits names, and every chain in cosmosRESTChains with Cosmos
//     SDK's broadcast path, is a REST POST the chain's spec, with what it imports, marks a write. A
//     reader on a path the chain does not send as a write is never used, and a chain ID that drifted
//     names nothing;
//   - every chain whose spec lists the broadcast path is in cosmosRESTChains or cosmosRESTExcluded,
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
		_, excluded := cosmosRESTExcluded[chainID]
		switch {
		case checked && excluded:
			both = append(both, chainID)
		case !checked && !excluded:
			unchecked = append(unchecked, chainID)
		}
	}
	assert.Empty(t, unchecked, "these chains serve Cosmos SDK's broadcast path and no one has checked how their node hashes a "+
		"transaction: check it, then list each in cosmosRESTChains (SHA-256 of the bytes) or cosmosRESTExcluded")
	assert.Empty(t, both, "these chains are in both cosmosRESTChains and cosmosRESTExcluded")
	for chainID := range cosmosRESTExcluded {
		_, found := catalog[chainID]
		assert.True(t, found, "cosmosRESTExcluded names %s, which lava-specs does not have", chainID)
	}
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
