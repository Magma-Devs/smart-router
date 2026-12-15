package rpcsmartrouter

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"net/url"
	"slices"
	"strings"

	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/crypto/blake2b"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// A REST write's transaction hash (MAG-5257; Part I R-L; Part V section 5, "Transaction hash") is the
// one the node's reply names, and where no reply names one, the one its chain's formula computes from
// the request, so a write whose outcome is unknown can still name the transaction the client looks up
// before it signs anything new. A submit with neither names none.
//
// The reply comes first, a deviation from the ticket's "read from the reply only when no formula
// exists": a reply that names a hash is the node's own word on the transaction it took, and one that
// disagrees with the formula proves the formula wrong for that body. relay_end and the hash a write's
// stated verdict names (writeTxHash) both read it so (restSubmitTxHash): a rejected write's node reply
// often names the hash, while the router's own unknown or not-sent reply has none to read.
//
// Both are keyed by chain ID and the submit's path as the spec names it. Cosmos SDK's broadcast path
// is read for the chains in cosmosRESTChains, whose nodes were each checked to hash a transaction
// as CometBFT does, and for Celestia's (celestiaRESTChains), whose node unwraps a blob transaction.
//
// A wrong hash is worse than none: a client told to look up a hash that names nothing signs again.
// So a formula names a hash only for a body the node reads as the same transaction: a JSON field is
// read by its key as the node reads it, never by Go's case-insensitive match, and a body the node
// would visibly shorten or rewrite (bytes past an extrinsic's stated length, a length prefix longer
// than it needs, a blob transaction in any but its plain form) names none. Four rewrites are left,
// each needing a client no SDK is: bytes inside an extrinsic's stated length past its call, which
// Sidecar drops when it encodes the extrinsic again; a compact integer inside the extrinsic written
// longer than it needs (a nonce, a tip or a Compact call argument), which polkadot.js decodes and
// Sidecar submits written short; a Tron protobuf java-tron serializes differently from how it came;
// and a Tron broadcasttransaction signed for one raw_data and sent with another, from an account that
// first listed on its own permission the key that signature recovers to (tronBroadcastTxID). A reply
// that names the node's own hash corrects relay_end in each.

// restTxFormula is one submit's formula: the hash of the transaction body carries, written as the
// chain writes it, and false when body carries none the formula can read.
type restTxFormula func(body []byte) (hash string, ok bool)

// restTxReply reads the hash a submit's reply names, written as the chain writes it, and "" when it
// names none.
type restTxReply func(reply []byte) string

// restSubmit is how one REST submit names its transaction: request, its formula over the request
// body, nil where the submit has none, and reply, its reader of the node's reply.
type restSubmit struct {
	request restTxFormula
	reply   restTxReply
}

// cosmosRESTSubmitPath is Cosmos SDK's broadcast path.
const cosmosRESTSubmitPath = "/cosmos/tx/v1beta1/txs"

// cosmosRESTChains are the chains whose REST broadcast's hash is computed as CometBFT computes it,
// SHA-256 of the transaction's bytes. Each node's CometBFT was checked (MAG-5257): read in its source
// (upstream cometbft, or the Sei, Secret, Osmosis, dYdX, Union, Kava, Akash, Agoric, Evmos or Neutron
// fork), named in its go.mod as upstream, or, for the forks whose source is not public (Injective,
// Fetch.ai), seen on a live node to report SHA-256 of the bytes it holds. A chain lava-specs adds with
// the broadcast path fails TestRESTWriteTxFormulasAreLavaSpecsWrites until it is checked and listed
// here or in celestiaRESTChains. The relay_end reads the reply's tx_response.txhash on any chain.
//
// 22 of them are also checked against a real transaction of their own network, the hash a public
// node's tx_search gave it (testdata/rest_tx_hash/cosmos_vectors.json, TestRESTWriteTxHash_CosmosChains;
// MAG-6229). For the other 20 no public node of the spec's network was found serving tx_search: AGRT,
// CANTO, ELYS, EVMOS, EVMOST, JUNT1, LAV1, NEUTRONT, SECRET, SECRETP, SEI, SEIT, SIDET, STRGZ, STRGZT,
// STRIDE, STRIDET, TSC, TSCT and UNIONT. They, and the three base specs, which name no network, stay
// listed on their source check.
var cosmosRESTChains = map[string]struct{}{
	// the base specs: Cosmos SDK on upstream CometBFT (v0.53.9's go.mod names cometbft v0.38.26 and
	// v0.54.5's names v0.39.4; both hash a Tx as tmhash.Sum, SHA-256)
	"COSMOSSDK":     {},
	"COSMOSSDK50":   {},
	"COSMOSSDK53":   {},
	"COSMOSSDK54":   {},
	"COSMOSSDKFULL": {},
	// upstream CometBFT, by go.mod (gaia, Axelar, Babylon, Canto, Elys, Juno, Lava, Side, Stargaze, Stride, TSC)
	"COSMOSHUB":  {},
	"COSMOSHUBT": {},
	"AXELAR":     {},
	"AXELART":    {},
	"BABYLON":    {},
	"BABYLONT":   {},
	"CANTO":      {},
	"ELYS":       {},
	"JUN1":       {},
	"JUNT1":      {},
	"LAV1":       {},
	"LAVA":       {},
	"SIDET":      {},
	"STRGZ":      {},
	"STRGZT":     {},
	"STRIDE":     {},
	"STRIDET":    {},
	"TSC":        {},
	"TSCT":       {},
	// a fork whose Tx.Hash is SHA-256 of the bytes, read in its source
	"AGR":      {},
	"AGRT":     {},
	"AKASH":    {},
	"AKASHT":   {},
	"DYDX":     {},
	"DYDXT":    {},
	"EVMOS":    {},
	"EVMOST":   {},
	"KAVA":     {},
	"KAVAT":    {},
	"NEUTRON":  {},
	"NEUTRONT": {},
	"OSMOSIS":  {},
	"OSMOSIST": {},
	"SECRET":   {},
	"SECRETP":  {},
	"SEI":      {},
	"SEIT":     {},
	"UNIONT":   {},
	// a fork whose source is not public, seen on a live node
	"FETCHAI":    {},
	"FETCHAIT":   {},
	"INJECTIVE":  {},
	"INJECTIVET": {},
}

// celestiaRESTChains are Celestia's chains, whose node, celestia-core, hashes a blob transaction's
// inner transaction rather than its bytes (celestiaTxBytesHash). CELESTIA is checked against a real
// mainnet transaction and blob transaction, and CELESTIATM against Mocha's; CELESTIATA, Arabica, runs
// the same software and had no public node to check.
var celestiaRESTChains = map[string]struct{}{
	"CELESTIA":   {},
	"CELESTIATA": {},
	"CELESTIATM": {},
}

// The networks' passphrases, from which a Stellar transaction's hash starts. Each chain's spec
// checks its nodes report the same one.
const (
	stellarMainnetPassphrase = "Public Global Stellar Network ; September 2015"
	stellarTestnetPassphrase = "Test SDF Network ; September 2015"
)

var (
	// Substrate API Sidecar's submits: /transaction, to the chain itself, and an Asset Hub's
	// /rc/transaction, to the relay chain it follows, whose hash is that relay chain's. Sidecar submits
	// both alike, on the chain's API or the relay chain's (TransactionSubmitService.submitTransaction).
	sidecarSubmit      = restSubmit{request: substrateExtrinsicHash, reply: sidecarReplyHash}
	sidecarSubmits     = map[string]restSubmit{"/transaction": sidecarSubmit}
	assetHubSubmits    = map[string]restSubmit{"/transaction": sidecarSubmit, "/rc/transaction": sidecarSubmit}
	cardanoSubmits     = map[string]restSubmit{"/tx/submit": {request: cardanoTxHash, reply: blockfrostReplyTxID}}
	tezosSubmits       = map[string]restSubmit{"/injection/operation": {request: tezosOperationHash, reply: tezosReplyOperationHash}}
	stellarMainnetSubs = stellarSubmits(stellarMainnetPassphrase)
	stellarTestnetSubs = stellarSubmits(stellarTestnetPassphrase)
	tronSubmits        = map[string]restSubmit{
		"/wallet/broadcasthex":         {request: tronBroadcastHexTxID, reply: tronReplyTxID},
		"/wallet/broadcasttransaction": {request: tronBroadcastTxID, reply: tronReplyTxID},
	}
	// Blockdaemon Ubiquity's submit, the Bitcoin family's REST write. Bitcoin reads a segwit
	// transaction, and Bitcoin Cash never does.
	bitcoinSubmits     = map[string]restSubmit{ubiquityTxSendPath: {request: bitcoinTxSendTxID, reply: ubiquityReplyTxID}}
	bitcoinCashSubmits = map[string]restSubmit{ubiquityTxSendPath: {request: bitcoinCashTxSendTxID, reply: ubiquityReplyTxID}}
)

// restWriteSubmits are the REST submits that name a hash, by chain ID and then by path. Cosmos SDK's
// broadcast is cosmosRESTChains' and celestiaRESTChains'.
//
// Every formula here is checked against real transactions in rest_write_tx_hash_test.go: each chain's
// own network's, and the hash its chain's software or explorer gave each (MAG-5257, MAG-6229). One
// chain has no vector of its own: KUSAMAASSETHUBT is Westend Asset Hub, as POLKADOTASSETHUBT is (the
// same genesis and chain name), and its /rc/transaction is Westend's, as POLKADOTASSETHUBT's is, so
// one vector checks both.
//
// Each chain's submit names a hash; none on the ticket is left reply-only. Outside it, DASH, DOGE, LTC,
// PEP, QTUM and ZCASH serve the same Ubiquity /tx/send and name none: their serializations (Litecoin's
// MWEB, Zcash's v5 transactions, Qtum's own) were not checked.
var restWriteSubmits = map[string]map[string]restSubmit{
	"POLKADOTASSETHUB":  assetHubSubmits,
	"POLKADOTASSETHUBT": assetHubSubmits,
	"KUSAMAASSETHUBT":   assetHubSubmits, // Westend Asset Hub, as POLKADOTASSETHUBT is
	"POLKADOTASSETHUBP": assetHubSubmits,
	"KUSAMAASSETHUB":    assetHubSubmits,
	"POLKADOT":          sidecarSubmits,
	"POLKADOTT":         sidecarSubmits, // Westend
	"POLYMESH":          sidecarSubmits,
	"POLYMESHT":         sidecarSubmits,
	"XLM":               stellarMainnetSubs,
	"XLMT":              stellarTestnetSubs,
	"CARDANO":           cardanoSubmits,
	"CARDANOT":          cardanoSubmits,
	"TEZOS":             tezosSubmits,
	"TEZOST":            tezosSubmits,
	"TRX":               tronSubmits,
	"TRXN":              tronSubmits,
	"TRXT":              tronSubmits,
	"BTC":               bitcoinSubmits,
	"BTCT":              bitcoinSubmits,
	"BTCT4":             bitcoinSubmits,
	"BCH":               bitcoinCashSubmits,
	"BCHT":              bitcoinCashSubmits,
}

// restWriteTxHash is the hash of the transaction a REST submit to path on chainID sends in body, by
// the chain's formula. ok is false when the chain has no formula for path, or body carries no
// transaction the formula can read.
func restWriteTxHash(chainID, path string, body []byte) (hash string, ok bool) {
	path = "/" + strings.TrimPrefix(path, "/")
	if path == cosmosRESTSubmitPath {
		if _, listed := cosmosRESTChains[chainID]; listed {
			return cosmosTxBytesHash(body)
		}
		if _, celestia := celestiaRESTChains[chainID]; celestia {
			return celestiaTxBytesHash(body)
		}
		return "", false
	}
	submit, found := restWriteSubmits[chainID][path]
	if !found || submit.request == nil {
		return "", false
	}
	return submit.request(body)
}

// restReplyTxHash is the hash a REST submit's reply names, read as the chain's node writes it, or ""
// when the submit has no reader or the reply names none. Cosmos SDK's tx_response is relay_end's
// own (cosmosTxOutcome).
func restReplyTxHash(chainID, path string, reply []byte) string {
	submit, found := restWriteSubmits[chainID]["/"+strings.TrimPrefix(path, "/")]
	if !found || submit.reply == nil || len(reply) == 0 {
		return ""
	}
	return submit.reply(reply)
}

// restSubmitTxHash is the hash a REST submit names, reply first: the hash reply, the reply the client
// got, names (a Cosmos SDK tx_response.txhash on any chain, or the chain's reader, restReplyTxHash),
// and where it names none, the hash the chain's formula computes from the request
// (restRequestTxHash). reply is nil when the client got none from a node, and is not read over
// relayEndTxReplyLimit: a submit's answer is small. relay_end and a write's stated verdict
// (writeTxHash) both name this hash, so the header and the log never disagree.
func restSubmitTxHash(chainID string, protocolMessage chainlib.ProtocolMessage, reply []byte) string {
	if protocolMessage == nil {
		return ""
	}
	if api := protocolMessage.GetApi(); api != nil && len(reply) > 0 && len(reply) <= relayEndTxReplyLimit {
		if _, submit := cosmosTxSubmitMethods[strings.TrimPrefix(api.Name, "/")]; submit {
			if _, hash, _ := cosmosTxOutcome(reply); isCosmosTxHash(hash) {
				return hash
			}
		}
		if hash := restReplyTxHash(chainID, api.Name, reply); hash != "" {
			return hash
		}
	}
	return restRequestTxHash(chainID, protocolMessage)
}

// restRequestTxHash is restWriteTxHash of the REST request protocolMessage carries: its spec path
// and its body. It is "" for any other request, and for a submit whose chain has no formula or whose
// body the formula cannot read.
func restRequestTxHash(chainID string, protocolMessage chainlib.ProtocolMessage) string {
	if protocolMessage == nil || protocolMessage.IsBatch() {
		return ""
	}
	collection, api := protocolMessage.GetApiCollection(), protocolMessage.GetApi()
	if collection == nil || api == nil || collection.CollectionData.ApiInterface != spectypes.APIInterfaceRest {
		return ""
	}
	restMessage, isREST := protocolMessage.GetRPCMessage().(*rpcInterfaceMessages.RestMessage)
	if !isREST || restMessage == nil {
		return ""
	}
	hash, _ := restWriteTxHash(chainID, api.Name, restMessage.Msg)
	return hash
}

// jsonStringField is the string under key, by its exact key, in the JSON object body. A JavaScript or
// Java node reads the key as written; Go's struct decoding would also take "TX" for "tx". Of a key
// written twice, the last one counts, as JSON.parse and the node's own parser keep it.
func jsonStringField(body []byte, key string) (string, bool) {
	raw, found := jsonRawField(body, key)
	if !found {
		return "", false
	}
	var value string
	if json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	return value, true
}

// jsonStringFieldOnly is jsonStringField for a node whose JSON parser is not known: the string under
// key only when no other key in body matches key in another case. Go's struct decoding takes such a
// key for key, and the last one written, while JavaScript and Java read only key; a body with both
// is read otherwise by each, and names none.
func jsonStringFieldOnly(body []byte, key string) (string, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil {
		return "", false
	}
	for name := range fields {
		if name != key && strings.EqualFold(name, key) {
			return "", false
		}
	}
	var value string
	if raw, found := fields[key]; !found || json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	return value, true
}

// jsonRawField is the JSON value under key, by its exact key, in the JSON object body.
func jsonRawField(body []byte, key string) (json.RawMessage, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil {
		return nil, false
	}
	raw, found := fields[key]
	return raw, found
}

// isHash32Hex reports whether text is a 32-byte hash in hex, in either case: every hash a submit's
// reply names here is that size.
func isHash32Hex(text string) bool {
	if len(text) != 2*32 {
		return false
	}
	_, err := hex.DecodeString(text)
	return err == nil
}

// sidecarReplyHash is the hash Sidecar's submit answers, {"hash": "0x…"}: the hash the node's
// author_submitExtrinsic returned for the extrinsic Sidecar sent (substrate-api-sidecar
// TransactionSubmitService.submitTransaction).
func sidecarReplyHash(reply []byte) string {
	hash, found := jsonStringField(reply, "hash")
	if !found || !strings.HasPrefix(hash, "0x") || !isHash32Hex(hash[2:]) {
		return ""
	}
	return strings.ToLower(hash)
}

// horizonReplyHash is the hash a Horizon submit's reply names: the transaction resource's hash (a
// transaction a ledger took), the async submit's hash (its tx_status aside), or extras.hash of the
// timeout problem, which names the transaction Horizon could not confirm in time (stellar-horizon
// internal/actions submit_transaction.go and submit_transaction_async.go). A failed transaction's
// problem names none.
func horizonReplyHash(reply []byte) string {
	if hash, found := jsonStringField(reply, "hash"); found && isHash32Hex(hash) {
		return strings.ToLower(hash)
	}
	extras, found := jsonRawField(reply, "extras")
	if !found {
		return ""
	}
	if hash, found := jsonStringField(extras, "hash"); found && isHash32Hex(hash) {
		return strings.ToLower(hash)
	}
	return ""
}

// blockfrostReplyTxID is the transaction ID Blockfrost's /tx/submit answers with: a JSON string, 64
// hex digits (Blockfrost's OpenAPI, /tx/submit 200).
func blockfrostReplyTxID(reply []byte) string {
	var txID string
	if json.Unmarshal(reply, &txID) != nil || !isHash32Hex(txID) {
		return ""
	}
	return strings.ToLower(txID)
}

// tezosReplyOperationHash is the operation hash a Tezos node's injection answers with: a JSON
// string, the operation's ID in base58check with the operation hash's prefix (Octez RPC
// /injection/operation 200). One whose checksum or prefix is wrong names none.
func tezosReplyOperationHash(reply []byte) string {
	var operationHash string
	if json.Unmarshal(reply, &operationHash) != nil {
		return ""
	}
	decoded, err := base58Decode(operationHash)
	if err != nil || len(decoded) != len(tezosOperationHashPrefix)+32+4 || !bytes.HasPrefix(decoded, tezosOperationHashPrefix) {
		return ""
	}
	if base58CheckEncode(tezosOperationHashPrefix, decoded[len(tezosOperationHashPrefix):len(decoded)-4]) != operationHash {
		return ""
	}
	return operationHash
}

// tronReplyTxID is the txid a java-tron broadcast's reply carries, 32 bytes in hex: the ID of the
// transaction java-tron built from the request (BroadcastServlet, BroadcastHexServlet), or "".
func tronReplyTxID(reply []byte) string {
	txID, found := jsonStringField(reply, "txid")
	if !found || !isHash32Hex(txID) {
		return ""
	}
	return strings.ToLower(txID)
}

// ubiquityReplyTxID is the txid Ubiquity's /tx/send answers, {"id": "<txid>"} (its OpenAPI,
// tx_receipt), in lowercase hex. Its error ({"type", "code", "title", "status", "detail"}) names none.
func ubiquityReplyTxID(reply []byte) string {
	txID, found := jsonStringField(reply, "id")
	if !found || !isHash32Hex(txID) {
		return ""
	}
	return strings.ToLower(txID)
}

// substrateExtrinsicHash is a Substrate extrinsic's hash, as Sidecar's submit answers it:
// BLAKE2b-256 of the extrinsic's bytes, 0x-hex. The body is {"tx": "0x…"}, the extrinsic in 0x-hex.
//
// Sidecar decodes the extrinsic and submits it encoded again (api.tx, then author_submitExtrinsic), so
// bytes past the length its SCALE prefix gives are dropped, and a prefix longer than it needs is
// written short. A hash is named only when the prefix is in its shortest form and gives exactly the
// bytes that follow it. Two rewrites inside that length cannot be seen without the chain's metadata,
// and the formula then hashes bytes the node never sees:
//   - bytes past the extrinsic's call, which Sidecar drops;
//   - a compact integer written longer than it needs (a nonce, a tip or a Compact call argument):
//     polkadot.js's compact decoder does not ask for the shortest form, so Sidecar submits it short.
//
// Only an encoder that signs one encoding and sends another writes either, and no SDK does. Sidecar's
// reply, which names the node's own hash, corrects relay_end then. Both residuals are accepted, so
// the formula stays (owner sign-off, 9 Dec).
func substrateExtrinsicHash(body []byte) (string, bool) {
	tx, found := jsonStringField(body, "tx")
	if !found || !strings.HasPrefix(tx, "0x") {
		return "", false
	}
	extrinsic, err := hex.DecodeString(tx[2:])
	if err != nil || len(extrinsic) == 0 {
		return "", false
	}
	length, prefix, ok := scaleCompactLength(extrinsic)
	if !ok || uint64(len(extrinsic)-prefix) != length {
		return "", false
	}
	hash := blake2b.Sum256(extrinsic)
	return "0x" + hex.EncodeToString(hash[:]), true
}

// scaleCompactLength reads the SCALE compact integer data starts with (its two low bits give its
// mode: one byte, two, four, or a byte count then that many), and how many bytes it took. ok is
// false when data is too short for it, or it is not in its shortest form, which the chain's own
// decoder refuses.
func scaleCompactLength(data []byte) (value uint64, size int, ok bool) {
	if len(data) == 0 {
		return 0, 0, false
	}
	switch data[0] & 3 {
	case 0:
		return uint64(data[0] >> 2), 1, true
	case 1:
		if len(data) < 2 {
			return 0, 0, false
		}
		value = uint64(binary.LittleEndian.Uint16(data)) >> 2
		return value, 2, value >= 1<<6
	case 2:
		if len(data) < 4 {
			return 0, 0, false
		}
		value = uint64(binary.LittleEndian.Uint32(data)) >> 2
		return value, 4, value >= 1<<14
	default:
		count := int(data[0]>>2) + 4
		if count > 8 || len(data) < 1+count || data[count] == 0 {
			return 0, 0, false // over 64 bits, short, or a top byte of zero: not the shortest form
		}
		for i := count; i >= 1; i-- {
			value = value<<8 | uint64(data[i])
		}
		return value, 1 + count, value >= 1<<30
	}
}

// cosmosTxBytesHash is a Cosmos transaction's hash, as CometBFT names it: SHA-256 of the
// transaction's bytes, in uppercase hex. The body is the broadcast's (cosmosBroadcastTxBytes). A
// transaction Celestia's node would unwrap names none (cosmosTxMayBeWrapped).
func cosmosTxBytesHash(body []byte) (string, bool) {
	tx, found := cosmosBroadcastTxBytes(body)
	if !found || cosmosTxMayBeWrapped(tx) {
		return "", false
	}
	hash := sha256.Sum256(tx)
	return strings.ToUpper(hex.EncodeToString(hash[:])), true
}

// cosmosBroadcastTxBytes is the transaction a Cosmos SDK broadcast's body, {"tx_bytes": "<base64>",
// "mode": …}, carries, read as the SDK's REST gateway reads it (gogoproto jsonpb): the field's
// camelCase name, txBytes, wherever the body writes it, and its proto name, tx_bytes, otherwise.
func cosmosBroadcastTxBytes(body []byte) ([]byte, bool) {
	txBytes, found := jsonStringField(body, "txBytes")
	if !found {
		if _, written := jsonRawField(body, "txBytes"); written {
			return nil, false // txBytes is there, and no string: the gateway reads it, not tx_bytes
		}
		txBytes, found = jsonStringField(body, "tx_bytes")
	}
	if !found || txBytes == "" {
		return nil, false
	}
	tx, err := base64.StdEncoding.DecodeString(txBytes)
	if err != nil || len(tx) == 0 {
		return nil, false
	}
	return tx, true
}

// celestiaTxBytesHash is a Celestia transaction's hash, as celestia-core names it (types/tx.go,
// Tx.Hash): SHA-256 of a blob transaction's inner transaction, and of any other transaction's bytes,
// in uppercase hex. The body is the broadcast's (cosmosBroadcastTxBytes).
//
// celestia-core reads a blob transaction by its legacy rules at every app version
// (unwrapLegacyBlobTx): a BlobTx whose last type ID is "BLOB", with at least one blob and each blob's
// namespace ID 28 bytes; and an IndexWrapper, type ID "INDX", which older releases read first. A hash
// is named only where every reading agrees: a blob transaction in its plain form
// (celestiaBlobTxInner), or bytes neither reading unwraps (cosmosTxMayBeWrapped).
func celestiaTxBytesHash(body []byte) (string, bool) {
	tx, found := cosmosBroadcastTxBytes(body)
	if !found {
		return "", false
	}
	if inner, isBlobTx := celestiaBlobTxInner(tx); isBlobTx {
		tx = inner
	} else if cosmosTxMayBeWrapped(tx) {
		return "", false
	}
	hash := sha256.Sum256(tx)
	return strings.ToUpper(hex.EncodeToString(hash[:])), true
}

// The type IDs that mark Celestia's wrapped transactions, in field 3 of the protobuf that wraps one:
// a BlobTx a client submits, and the IndexWrapper a block holds.
const (
	celestiaBlobTxTypeID       = "BLOB"
	celestiaIndexWrapperTypeID = "INDX"
)

// celestiaNamespaceIDSize is the size of a blob's namespace ID (go-square share.NamespaceIDSize): its
// namespace without the version byte.
const celestiaNamespaceIDSize = 28

// celestiaBlobFieldTypes are the fields of celestia-core's Blob, by number, with their wire types:
// namespace_id, data, share_version, namespace_version and signer.
var celestiaBlobFieldTypes = map[protowire.Number]protowire.Type{
	1: protowire.BytesType,
	2: protowire.BytesType,
	3: protowire.VarintType,
	4: protowire.VarintType,
	5: protowire.BytesType,
}

// celestiaBlobTxInner is the inner transaction of tx when tx is a BlobTx in its plain form: only the
// BlobTx's fields, each bytes (tx once and not empty, at least one blob, type_id once and "BLOB"), and
// each blob in its plain form (celestiaBlobIsPlain). Every reading of a BlobTx gives such bytes the
// same inner transaction: celestia-core's legacy rules and its generated decoder, whose last
// occurrence of a field wins, and an IndexWrapper's, whose type ID it is not.
func celestiaBlobTxInner(tx []byte) ([]byte, bool) {
	var inner, typeID []byte
	txs, blobs, typeIDs := 0, 0, 0
	plain := true
	if !celestiaProtoFields(tx, func(num protowire.Number, typ protowire.Type, value []byte) {
		if typ != protowire.BytesType {
			plain = false
			return
		}
		switch num {
		case 1:
			inner, txs = value, txs+1
		case 2:
			blobs++
			plain = plain && celestiaBlobIsPlain(value)
		case 3:
			typeID, typeIDs = value, typeIDs+1
		default:
			plain = false
		}
	}) || !plain || txs != 1 || len(inner) == 0 || blobs == 0 || typeIDs != 1 || string(typeID) != celestiaBlobTxTypeID {
		return nil, false
	}
	return inner, true
}

// celestiaBlobIsPlain reports whether blob holds only a Blob's fields, each at most once and of its
// wire type, with a namespace ID of celestiaNamespaceIDSize bytes.
func celestiaBlobIsPlain(blob []byte) bool {
	var seen [6]bool
	namespaceSize := -1
	plain := true
	return celestiaProtoFields(blob, func(num protowire.Number, typ protowire.Type, value []byte) {
		want, known := celestiaBlobFieldTypes[num]
		if !known || typ != want || seen[num] {
			plain = false
			return
		}
		seen[num] = true
		if num == 1 {
			namespaceSize = len(value)
		}
	}) && plain && namespaceSize == celestiaNamespaceIDSize
}

// celestiaProtoFields calls field for each top-level field of a protobuf message, in wire order, with
// its wire type and, for a bytes field, its value; false when the message does not decode. Unlike
// rpcInterfaceMessages.ProtoWireFields, it also reports a fixed32, fixed64 or group field: celestia-core
// reads a BlobTx or a Blob with its own field written in another wire type as no BlobTx
// (types/blob_tx.go, scanLegacyBlobTx), so the plain form is decided on every field.
func celestiaProtoFields(message []byte, field func(num protowire.Number, typ protowire.Type, value []byte)) bool {
	for len(message) > 0 {
		num, typ, n := protowire.ConsumeTag(message)
		if n < 0 {
			return false
		}
		message = message[n:]
		var value []byte
		if typ == protowire.BytesType {
			value, n = protowire.ConsumeBytes(message)
		} else {
			n = protowire.ConsumeFieldValue(num, typ, message)
		}
		if n < 0 {
			return false
		}
		field(num, typ, value)
		message = message[n:]
	}
	return true
}

// cosmosTxMayBeWrapped reports whether tx may be one Celestia's node unwraps before it hashes it
// (celestia-core types/tx.go, Tx.Hash): its hash is then the inner transaction's, not tx's. It is
// true for any field 3 holding either type ID, and for bytes that are no protobuf at all, which
// celestia-core's own decoder may still read as one; a Cosmos transaction is a protobuf whose field
// 3 holds signatures. On another chain such a transaction names no hash either, which only leaves the
// reply's hash to name it.
func cosmosTxMayBeWrapped(tx []byte) bool {
	wrapped := false
	if !rpcInterfaceMessages.ProtoWireFields(tx, func(num protowire.Number, typ protowire.Type, _ uint64, value []byte) {
		if num == 3 && typ == protowire.BytesType && (string(value) == celestiaBlobTxTypeID || string(value) == celestiaIndexWrapperTypeID) {
			wrapped = true
		}
	}) {
		return true
	}
	return wrapped
}

// The Stellar envelope types a submit may carry (Stellar-transaction.x, EnvelopeType).
const (
	stellarEnvelopeTypeTxV0      = 0
	stellarEnvelopeTypeTx        = 2
	stellarEnvelopeTypeTxFeeBump = 5
)

// stellarMaxSignatures is the most signatures an envelope holds (DecoratedSignature signatures<20>),
// and stellarMaxSignatureSize the size of the longest (Signature opaque<64>).
const (
	stellarMaxSignatures    = 20
	stellarMaxSignatureSize = 64
)

// stellarSubmits are Horizon's submits on the network whose passphrase is passphrase.
func stellarSubmits(passphrase string) map[string]restSubmit {
	networkID := sha256.Sum256([]byte(passphrase))
	submit := restSubmit{
		request: func(body []byte) (string, bool) { return stellarTxHash(networkID, body) },
		reply:   horizonReplyHash,
	}
	return map[string]restSubmit{"/transactions": submit, "/transactions_async": submit}
}

// stellarTxHash is the hash of the transaction a Horizon submit sends, as Horizon writes it:
// SHA-256 of the network's ID, the envelope's type and the transaction's XDR (the
// TransactionSignaturePayload the signatures sign), in lowercase hex. The body is the form Horizon
// reads, tx=<the envelope's XDR in base64>; the spec sends every Stellar POST as one.
//
// A transaction envelope, a fee-bump envelope and the legacy v0 envelope are read; a fee-bump's hash
// is its own fee-bump transaction's, which wraps the inner one.
//
// stellar-core hashes a v0 transaction as the transaction it stands for
// (TransactionFrame::getContentsHash): the network's ID, the type ENVELOPE_TYPE_TX, the source
// account as a MuxedAccount of type KEY_TYPE_ED25519, which is 0, and the v0 transaction's XDR, which
// from its source account's key on is that transaction's own (its optional time bounds encode as
// Preconditions' PRECOND_NONE or PRECOND_TIME). The v0 envelope starts with its own type, also 0, so
// the payload is the network's ID, ENVELOPE_TYPE_TX, then the envelope up to its signatures.
func stellarTxHash(networkID [32]byte, body []byte) (string, bool) {
	form, err := url.ParseQuery(string(body))
	if err != nil {
		return "", false
	}
	envelope, err := base64.StdEncoding.DecodeString(form.Get("tx"))
	if err != nil || len(envelope) < 8 || len(envelope)%4 != 0 {
		return "", false
	}
	envelopeType := binary.BigEndian.Uint32(envelope)
	if envelopeType != stellarEnvelopeTypeTxV0 && envelopeType != stellarEnvelopeTypeTx && envelopeType != stellarEnvelopeTypeTxFeeBump {
		return "", false
	}
	end, ok := stellarSignaturesStart(envelope)
	if !ok {
		return "", false
	}
	payload := make([]byte, 0, len(networkID)+4+end)
	payload = append(payload, networkID[:]...)
	if envelopeType == stellarEnvelopeTypeTxV0 {
		// ENVELOPE_TYPE_TX, then the envelope's type, 0, which is the MuxedAccount's KEY_TYPE_ED25519.
		payload = binary.BigEndian.AppendUint32(payload, stellarEnvelopeTypeTx)
	}
	payload = append(payload, envelope[:end]...) // a v1 or fee-bump envelope's type is the payload's tag too
	hash := sha256.Sum256(payload)
	return hex.EncodeToString(hash[:]), true
}

// stellarSignaturesStart is where an envelope's signatures start, which is where its transaction
// ends: the signatures are the envelope's last field. The transaction's own XDR is not parsed (its
// operations take a whole XDR library to read). Instead, every 4-byte offset a signatures array
// could start at is tried, and the one offset from which a well-formed array ends exactly where the
// envelope does is the answer. ok is false when no offset or more than one fits.
func stellarSignaturesStart(envelope []byte) (start int, ok bool) {
	lowest := max(8, len(envelope)-4-stellarMaxSignatures*(8+stellarMaxSignatureSize))
	found := 0
	for offset := len(envelope) - 4; offset >= lowest; offset -= 4 {
		if stellarSignaturesEndAt(envelope, offset) {
			start, found = offset, found+1
		}
	}
	return start, found == 1
}

// stellarSignaturesEndAt reports whether a DecoratedSignature array read from offset (a count, then
// each signature's 4-byte hint and its length-prefixed, 4-byte-padded bytes) ends exactly at the
// envelope's end.
func stellarSignaturesEndAt(envelope []byte, offset int) bool {
	count := binary.BigEndian.Uint32(envelope[offset:])
	if count > stellarMaxSignatures {
		return false
	}
	at := offset + 4
	for range count {
		if at+8 > len(envelope) {
			return false
		}
		size := binary.BigEndian.Uint32(envelope[at+4:])
		if size > stellarMaxSignatureSize {
			return false
		}
		at += 8 + int(size+3)/4*4
		if at > len(envelope) {
			return false
		}
	}
	return at == len(envelope)
}

// cardanoTxHash is a Cardano transaction's ID: BLAKE2b-256 of its body's CBOR, the first item of the
// transaction's array, exactly as the transaction carries it, in lowercase hex. The body is the
// transaction's CBOR, as the submit takes it.
func cardanoTxHash(body []byte) (string, bool) {
	if len(body) == 0 || body[0]>>5 != cborMajorArray {
		return "", false
	}
	items, start, ok := cborArgument(body, 1, body[0]&0x1f)
	// [body, witnesses, auxiliary data], and from Alonzo on [body, witnesses, valid, auxiliary data].
	if !ok || (items != 3 && items != 4) || start >= len(body) || body[start]>>5 != cborMajorMap {
		return "", false
	}
	end, ok := cborItemEnd(body, start, 1)
	if !ok {
		return "", false
	}
	// The whole transaction is one well-formed item, so a truncated or padded body names none.
	at := end
	for range items - 1 {
		if at, ok = cborItemEnd(body, at, 1); !ok {
			return "", false
		}
	}
	if at != len(body) {
		return "", false
	}
	hash := blake2b.Sum256(body[start:end])
	return hex.EncodeToString(hash[:]), true
}

// tezosOperationHashPrefix is the base58check prefix of an operation hash, which writes it starting
// with "o".
var tezosOperationHashPrefix = []byte{5, 116}

// tezosOperationHash is a Tezos operation's hash: BLAKE2b-256 of the signed operation's bytes, in
// base58check with the operation hash's prefix. The body is a JSON string, the signed operation in
// hex, as the node's injection takes it.
func tezosOperationHash(body []byte) (string, bool) {
	var signedHex string
	if json.Unmarshal(body, &signedHex) != nil {
		return "", false
	}
	signed, err := hex.DecodeString(signedHex)
	if err != nil || len(signed) == 0 {
		return "", false
	}
	hash := blake2b.Sum256(signed)
	return base58CheckEncode(tezosOperationHashPrefix, hash[:]), true
}

// base58CheckEncode writes prefix and payload in base58 with their checksum: the first four bytes of
// SHA-256 of SHA-256 of them.
func base58CheckEncode(prefix, payload []byte) string {
	data := append(append([]byte{}, prefix...), payload...)
	first := sha256.Sum256(data)
	second := sha256.Sum256(first[:])
	return base58Encode(append(data, second[:4]...))
}

// tronBroadcastHexTxID is a Tron transaction's ID, as java-tron names it: SHA-256 of its raw_data's
// protobuf bytes, in lowercase hex. The body of broadcasthex is {"transaction": "<hex>"}: the whole
// Transaction in protobuf, whose raw_data is field 1. java-tron hashes raw_data as it serializes it
// again after parsing: a raw_data no protobuf library writes (fields out of order, a varint longer than
// it needs) would hash otherwise. Only a malformed encoder writes one, and java-tron's reply, whose
// txid names its own hash, corrects relay_end then.
func tronBroadcastHexTxID(body []byte) (string, bool) {
	transactionHex, found := jsonStringField(body, "transaction")
	if !found {
		return "", false
	}
	transaction, err := hex.DecodeString(transactionHex)
	if err != nil || len(transaction) == 0 {
		return "", false
	}
	// raw_data is a message: java-tron merges every occurrence into one and hashes that, so a hash is
	// named only for a transaction that writes it once.
	var rawData []byte
	occurrences := 0
	if !rpcInterfaceMessages.ProtoWireFields(transaction, func(num protowire.Number, typ protowire.Type, _ uint64, value []byte) {
		if num == 1 {
			occurrences++
			if typ == protowire.BytesType {
				rawData = value
			}
		}
	}) || occurrences != 1 || len(rawData) == 0 {
		return "", false
	}
	hash := sha256.Sum256(rawData)
	return hex.EncodeToString(hash[:]), true
}

// tronBroadcastTxID is a Tron transaction's ID for broadcasttransaction's body, the transaction in
// JSON as java-tron writes it: {"txID", "raw_data", "raw_data_hex", "signature": […], "visible"}.
// java-tron builds the transaction from raw_data (Util.packTransaction), so raw_data_hex and txID are
// the client's claims, and computing java-tron's own ID of raw_data takes its JSON format for every
// contract type. The claim, SHA-256 of raw_data_hex in lowercase hex, is named only when the first
// signature proves it: recovered over the claim, it gives the key of the owner_address of raw_data's
// one contract, the account the transaction runs as; and txID, where written, is the claim.
//
// java-tron runs a transaction only when each signature, recovered over java-tron's own ID, gives a
// key the account's permission lists. Recovered over another hash, a signature gives another key,
// which a permission lists only when the account listed it first, knowing both hashes. So a
// transaction java-tron runs under such a body has the claimed ID, and one it refuses ran under none.
// That listing is the residual: only an account that deliberately lists the address a mismatched
// signature recovers to reaches it, and only that account is misled. java-tron's reply, whose txid
// names its own ID, corrects relay_end and a rejected verdict whenever any node answers. It is
// accepted as the two Substrate residuals are (owner sign-off, 9 Dec), and
// TestRESTWriteTxHash_TronJSONSignedForAnotherRawDataIsAKnownResidual pins it.
func tronBroadcastTxID(body []byte) (string, bool) {
	rawDataHex, found := jsonStringField(body, "raw_data_hex")
	if !found {
		return "", false
	}
	rawData, err := hex.DecodeString(rawDataHex)
	if err != nil || len(rawData) == 0 {
		return "", false
	}
	claim := sha256.Sum256(rawData)
	txID := hex.EncodeToString(claim[:])
	if _, written := jsonRawField(body, "txID"); written {
		if stated, isString := jsonStringField(body, "txID"); !isString || !strings.EqualFold(stated, txID) {
			return "", false
		}
	}
	owner, ok := tronBroadcastOwner(body)
	if !ok {
		return "", false
	}
	var signatures []string
	if raw, found := jsonRawField(body, "signature"); !found || json.Unmarshal(raw, &signatures) != nil || len(signatures) == 0 {
		return "", false
	}
	signature, err := hex.DecodeString(signatures[0])
	if err != nil || len(signature) != crypto.SignatureLength {
		return "", false
	}
	recoveryID := signature[crypto.RecoveryIDOffset]
	if recoveryID >= 27 {
		recoveryID -= 27 // java-tron takes the recovery ID as 0 or 1, and as 27 or 28
	}
	signer, ok := recoverSender(claim[:], new(big.Int).SetUint64(uint64(recoveryID)), new(big.Int).SetBytes(signature[:32]), new(big.Int).SetBytes(signature[32:64]))
	if !ok || signer != "0x"+hex.EncodeToString(owner[1:]) {
		return "", false
	}
	return txID, true
}

// tronAddressPrefix is the byte a Tron address's 20 bytes follow, and tronAddressSize its size. In
// text an address is tronHexAddressLength hex digits, or tronBase58AddressLength characters of
// base58check: its 21 bytes and a 4-byte checksum, which with the prefix 0x41 always take 34.
const (
	tronAddressPrefix       = 0x41
	tronAddressSize         = 21
	tronHexAddressLength    = 2 * tronAddressSize
	tronBase58AddressLength = 34
)

// tronOwnerBase58Decode and tronOwnerHexDecode read an owner_address's text, in base58check and in
// hex. tronBroadcastOwner calls them through these variables, which a test replaces to see the texts
// they read.
var (
	tronOwnerBase58Decode = base58Decode
	tronOwnerHexDecode    = hex.DecodeString
)

// tronBroadcastOwner is the owner_address of the one contract in a broadcasttransaction body's
// raw_data, read as java-tron reads it (Util.getVisiblePost, then JsonFormat): in hex, or in
// base58check where the body's visible is true. ok is false for a raw_data with other than one
// contract, which java-tron refuses, and for a visible or an address in any other form. A text of
// another length than an address's is no address, and is not decoded.
func tronBroadcastOwner(body []byte) ([]byte, bool) {
	visible := false
	if raw, written := jsonRawField(body, "visible"); written {
		switch string(bytes.TrimSpace(raw)) {
		case "true":
			visible = true
		case "false":
		default:
			return nil, false
		}
	}
	contracts, found := jsonRawPath(body, "raw_data", "contract")
	var contract []json.RawMessage
	if !found || json.Unmarshal(contracts, &contract) != nil || len(contract) != 1 {
		return nil, false
	}
	ownerJSON, found := jsonRawPath(contract[0], "parameter", "value", "owner_address")
	var ownerText string
	if !found || json.Unmarshal(ownerJSON, &ownerText) != nil {
		return nil, false
	}
	var owner []byte
	if visible {
		if len(ownerText) != tronBase58AddressLength {
			return nil, false
		}
		decoded, err := tronOwnerBase58Decode(ownerText)
		if err != nil || len(decoded) != tronAddressSize+4 || base58CheckEncode(nil, decoded[:tronAddressSize]) != ownerText {
			return nil, false
		}
		owner = decoded[:tronAddressSize]
	} else {
		if len(ownerText) != tronHexAddressLength {
			return nil, false
		}
		decoded, err := tronOwnerHexDecode(ownerText)
		if err != nil {
			return nil, false
		}
		owner = decoded
	}
	if len(owner) != tronAddressSize || owner[0] != tronAddressPrefix {
		return nil, false
	}
	return owner, true
}

// jsonRawPath is the JSON value under keys, each by its exact key, in nested JSON objects from body.
func jsonRawPath(body []byte, keys ...string) (json.RawMessage, bool) {
	value := json.RawMessage(body)
	for _, key := range keys {
		var found bool
		if value, found = jsonRawField(value, key); !found {
			return nil, false
		}
	}
	return value, true
}

// ubiquityTxSendPath is Blockdaemon Ubiquity's submit, the Bitcoin family's REST write. Its OpenAPI:
// POST /{protocol}/{network}/tx/send takes signed_tx, {"tx": "<the signed transaction in hex>"}, and
// answers tx_receipt, {"id": "<txid>"}.
const ubiquityTxSendPath = "/tx/send"

// bitcoinMaxSize is the largest count or length a Bitcoin node reads in a CompactSize (MAX_SIZE in
// serialize.h, Bitcoin Core's and Bitcoin Cash Node's alike).
const bitcoinMaxSize = 0x02000000

// bitcoinTxSendTxID and bitcoinCashTxSendTxID are ubiquityTxID on a chain that reads a segwit
// transaction (Bitcoin, since BIP 144) and on one that never does (Bitcoin Cash).
func bitcoinTxSendTxID(body []byte) (string, bool)     { return ubiquityTxID(body, true) }
func bitcoinCashTxSendTxID(body []byte) (string, bool) { return ubiquityTxID(body, false) }

// ubiquityTxID is the txid of the transaction a Ubiquity /tx/send carries, as the node names it:
// SHA-256 of SHA-256 of the transaction written without its witness, its bytes reversed, in lowercase
// hex. segwit is whether the chain reads a witness. A txid hashes no witness, so a service that writes
// the transaction again before the node gets it names the same one.
//
// Ubiquity's JSON parser is not public, so tx is read only where every parser reads the same field
// (jsonStringFieldOnly).
func ubiquityTxID(body []byte, segwit bool) (string, bool) {
	txHex, found := jsonStringFieldOnly(body, "tx")
	if !found {
		return "", false
	}
	tx, err := hex.DecodeString(txHex)
	if err != nil {
		return "", false
	}
	stripped, ok := bitcoinTxWithoutWitness(tx, segwit)
	if !ok {
		return "", false
	}
	first := sha256.Sum256(stripped)
	txID := sha256.Sum256(first[:])
	slices.Reverse(txID[:])
	return hex.EncodeToString(txID[:]), true
}

// bitcoinTxWithoutWitness is tx written without its witness, the bytes its txid hashes, read as
// bitcoind's sendrawtransaction reads it (DecodeHexTx, then UnserializeTransaction, which must end
// where tx does): the version, the inputs, the outputs and the lock time, and where segwit, after the
// version a marker byte of zero and a flag of exactly one, and after the outputs each input's witness,
// at least one of them not empty. ok is false for any other bytes, which the node refuses, and for a
// transaction with no input, which it refuses too.
func bitcoinTxWithoutWitness(tx []byte, segwit bool) ([]byte, bool) {
	r := bitcoinReader{data: tx}
	r.skip(4) // the version
	witness := segwit && len(tx) > 5 && tx[4] == 0
	if witness {
		if tx[5] != 1 {
			return nil, false // a flag the node does not know
		}
		r.skip(2)
	}
	inputsAt := r.at
	inputs := r.compactSize()
	if inputs == 0 {
		return nil, false
	}
	for range inputs {
		r.skip(32 + 4)          // the outpoint: the previous transaction's ID and its output's index
		r.skip(r.compactSize()) // the script
		r.skip(4)               // the sequence
		if r.failed {
			return nil, false
		}
	}
	for range r.compactSize() {
		r.skip(8)               // the amount
		r.skip(r.compactSize()) // the script
		if r.failed {
			return nil, false
		}
	}
	outputsEnd := r.at
	if witness {
		empty := true
		for range inputs {
			for range r.compactSize() {
				r.skip(r.compactSize()) // one item of the input's witness stack
				empty = false
				if r.failed {
					return nil, false
				}
			}
		}
		if empty {
			return nil, false // the node's "Superfluous witness record"
		}
	}
	r.skip(4) // the lock time
	if r.failed || r.at != len(tx) {
		return nil, false
	}
	stripped := make([]byte, 0, 4+outputsEnd-inputsAt+4)
	stripped = append(stripped, tx[:4]...)
	stripped = append(stripped, tx[inputsAt:outputsEnd]...)
	return append(stripped, tx[len(tx)-4:]...), true
}

// bitcoinReader reads a Bitcoin transaction's fields in order. Once a read fails, every later one
// fails too, and failed says so.
type bitcoinReader struct {
	data   []byte
	at     int
	failed bool
}

// skip passes n bytes.
func (r *bitcoinReader) skip(n uint64) {
	if r.failed || n > uint64(len(r.data)-r.at) {
		r.failed = true
		return
	}
	r.at += int(n)
}

// compactSize reads a CompactSize as the node reads a count or a length (ReadCompactSize, with its
// range check): in its shortest form, and no more than bitcoinMaxSize.
func (r *bitcoinReader) compactSize() uint64 {
	if r.failed || r.at >= len(r.data) {
		r.failed = true
		return 0
	}
	first := r.data[r.at]
	r.at++
	var size int
	var least uint64
	switch first {
	case 0xfd:
		size, least = 2, 0xfd
	case 0xfe:
		size, least = 4, 1<<16
	case 0xff:
		size, least = 8, 1<<32
	default:
		return uint64(first)
	}
	if len(r.data)-r.at < size {
		r.failed = true
		return 0
	}
	var value uint64
	for i := size - 1; i >= 0; i-- {
		value = value<<8 | uint64(r.data[r.at+i])
	}
	r.at += size
	if value < least || value > bitcoinMaxSize {
		r.failed = true
		return 0
	}
	return value
}

// The CBOR major types the readers below name (RFC 8949 section 3.1).
const (
	cborMajorUnsigned = 0
	cborMajorNegative = 1
	cborMajorBytes    = 2
	cborMajorText     = 3
	cborMajorArray    = 4
	cborMajorMap      = 5
	cborMajorTag      = 6
	cborMajorSimple   = 7
)

// cborMaxDepth bounds how deep cborItemEnd reads nested items, so a hostile body cannot exhaust the
// stack. A Cardano transaction nests a few levels, Plutus data in it a few dozen.
const cborMaxDepth = 256

// cborIndefinite is the additional information of an item of indefinite length, and cborBreak the
// byte that ends one.
const (
	cborIndefinite = 31
	cborBreak      = 0xff
)

// cborItemEnd is the offset just past the one well-formed CBOR data item at data[offset:], read at
// nesting depth depth. ok is false when there is no such item.
func cborItemEnd(data []byte, offset, depth int) (end int, ok bool) {
	if depth > cborMaxDepth || offset >= len(data) {
		return 0, false
	}
	major, info := data[offset]>>5, data[offset]&0x1f
	offset++
	if info == cborIndefinite {
		// Only strings, arrays and maps have an indefinite length, and a break ends only one of them
		// (RFC 8949 section 3.2): on any other major type, or as an item, it is not well-formed.
		switch major {
		case cborMajorBytes, cborMajorText, cborMajorArray, cborMajorMap:
			return cborIndefiniteEnd(data, offset, depth, major)
		default:
			return 0, false
		}
	}
	argument, offset, ok := cborArgument(data, offset, info)
	if !ok {
		return 0, false
	}
	remaining := uint64(len(data) - offset)
	switch major {
	case cborMajorUnsigned, cborMajorNegative, cborMajorSimple:
		return offset, true
	case cborMajorBytes, cborMajorText:
		if argument > remaining {
			return 0, false
		}
		return offset + int(argument), true
	case cborMajorArray, cborMajorMap:
		count := argument
		if major == cborMajorMap {
			if count > remaining/2 {
				return 0, false
			}
			count *= 2
		}
		if count > remaining { // every item takes at least a byte
			return 0, false
		}
		for range count {
			if offset, ok = cborItemEnd(data, offset, depth+1); !ok {
				return 0, false
			}
		}
		return offset, true
	case cborMajorTag:
		return cborItemEnd(data, offset, depth+1)
	default:
		return 0, false
	}
}

// cborIndefiniteEnd is the end of an item of indefinite length whose head ends at offset: a string's
// definite chunks of its own major type, or an array's items or a map's pairs, up to the break.
func cborIndefiniteEnd(data []byte, offset, depth int, major byte) (end int, ok bool) {
	for {
		if offset >= len(data) {
			return 0, false
		}
		if data[offset] == cborBreak {
			return offset + 1, true
		}
		switch major {
		case cborMajorBytes, cborMajorText:
			if data[offset]>>5 != major || data[offset]&0x1f == cborIndefinite {
				return 0, false
			}
		case cborMajorArray, cborMajorMap:
		default:
			return 0, false
		}
		if offset, ok = cborItemEnd(data, offset, depth+1); !ok {
			return 0, false
		}
		if major == cborMajorMap {
			if offset, ok = cborItemEnd(data, offset, depth+1); !ok {
				return 0, false
			}
		}
	}
}

// cborArgument is a head's argument, given its additional information info and the offset its
// following bytes start at, and the offset just past them.
func cborArgument(data []byte, offset int, info byte) (argument uint64, end int, ok bool) {
	if info < 24 {
		return uint64(info), offset, true
	}
	if info > 27 {
		return 0, 0, false
	}
	size := 1 << (info - 24)
	if offset+size > len(data) {
		return 0, 0, false
	}
	for _, b := range data[offset : offset+size] {
		argument = argument<<8 | uint64(b)
	}
	return argument, offset + size, true
}
