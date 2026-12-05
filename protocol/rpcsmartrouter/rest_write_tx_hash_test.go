package rpcsmartrouter

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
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
	restTxStellarTestnetFeeBumpEnvelope = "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"
	restTxStellarTestnetFeeBumpHash     = "e38aaf11c7214836fa13e58dbc509c8509cb3fd6a6e9971fea0e37b5fbad2ff3"

	// block 34187549
	restTxCosmosHubTxBytes = "CqABCp0BCiMvY29zbW9zLnN0YWtpbmcudjFiZXRhMS5Nc2dEZWxlZ2F0ZRJ2Ci1jb3Ntb3Mxa3BqejZhaGxwNXVxdWEzdGd5Y2RlcmVxeW5qZTY4cTVlYXVlaHISNGNvc21vc3ZhbG9wZXIxdnlnMGZqcXhrZ3d6NzB2bmt6ejl5NnozdDY0Z3J4cjNqZDY5dGwaDwoFdWF0b20SBjYwMDAwMBJoClEKRgofL2Nvc21vcy5jcnlwdG8uc2VjcDI1NmsxLlB1YktleRIjCiEDRtHOk4HiVthrBqzaEzHCGOEEAyDo7Iui7dznpUd+zxUSBAoCCH8Y8QoSEwoNCgV1YXRvbRIEMzM5MBC3vSIaQDTBBgYz0sYl8Glz83loi8EKfLdhhWVT0t458+4SbYk9A6CUuXKIt3Klap9uqkCUmTDOsYsNtxwKcK4k5rwnEhc="
	restTxCosmosHubHash    = "02DC024C94468FCECD86A8E7BEC4501F4765CD5BD581207254B6156E40F89809"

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
// JSON; txID is the client's own claim.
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

// Each chain's formula gives a real transaction the hash its chain's software gave it.
func TestRESTWriteTxHash_RealTransactions(t *testing.T) {
	cases := []struct {
		name, chainID, path, body, want string
	}{
		{"polkadot_asset_hub", "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), restTxPolkadotAssetHubHash},
		{"westend_asset_hub", "POLKADOTASSETHUBT", "/transaction", restTxSidecarBody(restTxWestendAssetHubExtrinsic), restTxWestendAssetHubHash},
		{"polymesh", "POLYMESH", "/transaction", restTxSidecarBody(restTxPolymeshExtrinsic), restTxPolymeshHash},
		{"stellar_mainnet", "XLM", "/transactions", restTxStellarForm(restTxStellarMainnetTxEnvelope), restTxStellarMainnetTxHash},
		{"stellar_mainnet_fee_bump", "XLM", "/transactions", restTxStellarForm(restTxStellarMainnetFeeBumpEnvelope), restTxStellarMainnetFeeBumpHash},
		{"stellar_mainnet_async", "XLM", "/transactions_async", restTxStellarForm(restTxStellarMainnetTxEnvelope), restTxStellarMainnetTxHash},
		{"stellar_testnet", "XLMT", "/transactions", restTxStellarForm(restTxStellarTestnetTxEnvelope), restTxStellarTestnetTxHash},
		{"stellar_testnet_fee_bump", "XLMT", "/transactions", restTxStellarForm(restTxStellarTestnetFeeBumpEnvelope), restTxStellarTestnetFeeBumpHash},
		{"cosmos_hub", "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), restTxCosmosHubHash},
		// The path is Cosmos SDK's own, so every chain that serves it hashes as CometBFT does.
		{"cosmos_sdk_path_on_any_chain", "OSMOSIS", "cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), restTxCosmosHubHash},
		{"cardano_mainnet", "CARDANO", "/tx/submit", restTxHexBytes(t, restTxCardanoMainnetCBOR), restTxCardanoMainnetHash},
		{"cardano_preprod", "CARDANOT", "/tx/submit", restTxHexBytes(t, restTxCardanoPreprodCBOR), restTxCardanoPreprodHash},
		{"tezos_mainnet", "TEZOS", "/injection/operation", restTxTezosBody(restTxTezosMainnetSigned), restTxTezosMainnetHash},
		{"tezos_shadownet", "TEZOST", "/injection/operation", restTxTezosBody(restTxTezosShadownetSigned), restTxTezosShadownetHash},
		{"tron_mainnet", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronMainnetTxID, restTxTronMainnetRawData, restTxTronMainnetSignature), restTxTronMainnetTxID},
		{"tron_nile", "TRXN", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronNileRawData, restTxTronNileSignature), restTxTronNileTxID},
		{"tron_shasta", "TRXT", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronShastaTxID, restTxTronShastaRawData, restTxTronShastaSignature), restTxTronShastaTxID},
		{"tron_mainnet_hex", "TRX", "/wallet/broadcasthex", restTxTronBroadcastHexBody(t, restTxTronMainnetRawData, restTxTronMainnetSignature), restTxTronMainnetTxID},
		// The txID a client writes is its own claim: the hash is computed from raw_data.
		{"tron_claimed_txid_not_read", "TRX", "/wallet/broadcasttransaction", restTxTronBroadcastBody(restTxTronNileTxID, restTxTronMainnetRawData, restTxTronMainnetSignature), restTxTronMainnetTxID},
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
	cardano := restTxHexBytes(t, restTxCardanoMainnetCBOR)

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
		{"cardano_empty", "CARDANO", "/tx/submit", ``},
		{"cardano_hex_text", "CARDANO", "/tx/submit", restTxCardanoMainnetCBOR},
		{"cardano_trailing_byte", "CARDANO", "/tx/submit", cardano + "\x00"},
		{"cardano_truncated", "CARDANO", "/tx/submit", cardano[:len(cardano)-1]},
		{"cardano_not_an_array", "CARDANO", "/tx/submit", "\xa0"},
		{"cardano_two_items", "CARDANO", "/tx/submit", "\x82\xa0\xa0"},
		{"cardano_body_not_a_map", "CARDANO", "/tx/submit", "\x84\x80\xa0\xf5\xf6"},
		{"tezos_not_a_string", "TEZOS", "/injection/operation", `{"op":"00"}`},
		{"tezos_not_hex", "TEZOS", "/injection/operation", `"zz"`},
		{"tezos_empty", "TEZOS", "/injection/operation", `""`},
		{"tron_no_raw_data", "TRX", "/wallet/broadcasttransaction", `{"txID":"` + restTxTronMainnetTxID + `"}`},
		{"tron_hex_not_proto", "TRX", "/wallet/broadcasthex", `{"transaction":"ff"}`},
		{"tron_hex_no_raw_data", "TRX", "/wallet/broadcasthex", `{"transaction":"1200"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hash, ok := restWriteTxHash(tc.chainID, tc.path, []byte(tc.body))
			require.False(t, ok)
			require.Empty(t, hash)
		})
	}
}

// Every prefix of every real body is read without a panic; the envelope- and CBOR-shaped ones name
// no hash once cut.
func TestRESTWriteTxHash_TruncatedBodiesNeverPanic(t *testing.T) {
	bodies := []struct {
		chainID, path, body string
		cutNamesNone        bool
	}{
		{"POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), false},
		{"XLM", "/transactions", restTxStellarForm(restTxStellarMainnetFeeBumpEnvelope), false},
		{"CARDANO", "/tx/submit", restTxHexBytes(t, restTxCardanoMainnetCBOR), true},
		{"TEZOS", "/injection/operation", restTxTezosBody(restTxTezosMainnetSigned), false},
		{"TRX", "/wallet/broadcasthex", restTxTronBroadcastHexBody(t, restTxTronMainnetRawData, restTxTronMainnetSignature), false},
		{"COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), false},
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
      {"name": "/cosmos/tx/v1beta1/txs", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}}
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

// relay_end names a REST submit's transaction by its chain's formula, from the request: with no
// reply at all (a write nobody answered), and ahead of a Cosmos reply's own hash.
func TestRelayEnd_RESTWriteTxHashFromTheRequest(t *testing.T) {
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

	require.Equal(t, restTxPolkadotAssetHubHash, read(t, "POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), "").txHash)
	require.Equal(t, restTxStellarTestnetTxHash, read(t, "XLMT", "/transactions", restTxStellarForm(restTxStellarTestnetTxEnvelope), "").txHash)

	// The request's hash, whatever hash the reply names.
	otherHash := `{"tx_response":{"txhash":"` + relayEndCosmosHash + `","code":0}}`
	require.Equal(t, restTxCosmosHubHash, read(t, "COSMOSHUB", "/cosmos/tx/v1beta1/txs", restTxCosmosBody(restTxCosmosHubTxBytes), otherHash).txHash)
	// With no formula the request can meet, the reply's.
	require.Equal(t, relayEndCosmosHash, read(t, "COSMOSHUB", "/cosmos/tx/v1beta1/txs", `{"tx":{"body":{}},"mode":"BROADCAST_MODE_SYNC"}`, otherHash).txHash)

	// A chain with no formula names none.
	require.Empty(t, read(t, "ETH1", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), "").txHash)
}

// writeTxHash, the hash a write's verdict names, reads a REST submit by its chain's formula too.
func TestWriteTxHash_REST(t *testing.T) {
	for _, tc := range []struct{ chainID, url, body, want string }{
		{"POLKADOTASSETHUB", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), restTxPolkadotAssetHubHash},
		{"XLM", "/transactions", restTxStellarForm(restTxStellarMainnetFeeBumpEnvelope), restTxStellarMainnetFeeBumpHash},
		{"ETH1", "/transaction", restTxSidecarBody(restTxPolkadotAssetHubExtrinsic), ""},
	} {
		server := newRelayEndServer(t, tc.chainID, spectypes.APIInterfaceRest, restTxParser(t, tc.chainID))
		protocolMessage, err := server.ParseRelay(context.Background(), tc.url, tc.body, http.MethodPost, relayEndNoCustomerID, "", nil)
		require.NoError(t, err)
		require.Equal(t, tc.want, server.writeTxHash(protocolMessage), tc.chainID)
	}
}
