package rpcsmartrouter

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"strings"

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
// as CometBFT does.
//
// A wrong hash is worse than none: a client told to look up a hash that names nothing signs again.
// So a formula names a hash only for a body the node reads as the same transaction: a JSON field is
// read by its key as the node reads it, never by Go's case-insensitive match, and a body the node
// would visibly shorten or rewrite (bytes past an extrinsic's stated length, a length prefix longer
// than it needs, a blob transaction) names none. Three rewrites are left, each needing an encoder no
// SDK is: bytes inside an extrinsic's stated length past its call, which Sidecar drops when it encodes
// the extrinsic again; a compact integer inside the extrinsic written longer than it needs (a nonce, a
// tip or a Compact call argument), which polkadot.js decodes and Sidecar submits written short; and a
// Tron protobuf java-tron serializes differently from how it came. A reply that names the node's own
// hash corrects relay_end in each.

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
// here or in cosmosRESTExcluded. The relay_end reads the reply's tx_response.txhash on any chain.
var cosmosRESTChains = map[string]struct{}{
	// the base specs: Cosmos SDK on upstream CometBFT
	"COSMOSSDK":     {},
	"COSMOSSDK50":   {},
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

// cosmosRESTExcluded are the chains whose node hashes some transactions otherwise: their broadcast
// gets no hash from the request, only the one its reply names.
var cosmosRESTExcluded = map[string]string{
	// celestia-core's Tx.Hash hashes the transaction inside a blob transaction or an index wrapper.
	"CELESTIA":   "celestia-core unwraps blob transactions",
	"CELESTIATA": "celestia-core unwraps blob transactions",
	"CELESTIATM": "celestia-core unwraps blob transactions",
}

// The networks' passphrases, from which a Stellar transaction's hash starts. Each chain's spec
// checks its nodes report the same one.
const (
	stellarMainnetPassphrase = "Public Global Stellar Network ; September 2015"
	stellarTestnetPassphrase = "Test SDF Network ; September 2015"
)

var (
	// Substrate API Sidecar's submit to the chain itself, and the one whose chain has no checked
	// vector, which names only the reply's hash. Its /rc/transaction, a submit to the relay chain an
	// Asset Hub follows, has no formula: no relay chain extrinsic was checked against it.
	sidecarSubmit      = restSubmit{request: substrateExtrinsicHash, reply: sidecarReplyHash}
	sidecarReplyOnly   = restSubmit{reply: sidecarReplyHash}
	assetHubSubmits    = map[string]restSubmit{"/transaction": sidecarSubmit, "/rc/transaction": sidecarReplyOnly}
	assetHubReplyOnly  = map[string]restSubmit{"/transaction": sidecarReplyOnly, "/rc/transaction": sidecarReplyOnly}
	cardanoSubmits     = map[string]restSubmit{"/tx/submit": {request: cardanoTxHash, reply: blockfrostReplyTxID}}
	tezosSubmits       = map[string]restSubmit{"/injection/operation": {request: tezosOperationHash, reply: tezosReplyOperationHash}}
	stellarMainnetSubs = stellarSubmits(stellarMainnetPassphrase)
	stellarTestnetSubs = stellarSubmits(stellarTestnetPassphrase)
	// java-tron's broadcasttransaction builds the transaction from its raw_data in JSON, so the
	// body's raw_data_hex and txID are the client's claims: it has no formula, only the reply's txid.
	tronSubmits = map[string]restSubmit{
		"/wallet/broadcasthex":         {request: tronBroadcastHexTxID, reply: tronReplyTxID},
		"/wallet/broadcasttransaction": {reply: tronReplyTxID},
	}
)

// restWriteSubmits are the REST submits that name a hash, by chain ID and then by path. Cosmos SDK's
// broadcast is cosmosRESTChains'.
var restWriteSubmits = map[string]map[string]restSubmit{
	"POLKADOTASSETHUB":  assetHubSubmits,
	"POLKADOTASSETHUBT": assetHubSubmits,
	"KUSAMAASSETHUBT":   assetHubSubmits, // Westend Asset Hub, as POLKADOTASSETHUBT is
	"POLKADOTASSETHUBP": assetHubReplyOnly,
	"KUSAMAASSETHUB":    assetHubReplyOnly,
	"POLKADOT":          {"/transaction": sidecarReplyOnly},
	"POLKADOTT":         {"/transaction": sidecarReplyOnly},
	"POLYMESH":          {"/transaction": sidecarSubmit},
	"POLYMESHT":         {"/transaction": sidecarReplyOnly},
	"XLM":               stellarMainnetSubs,
	"XLMT":              stellarTestnetSubs,
	"CARDANO":           cardanoSubmits,
	"CARDANOT":          cardanoSubmits,
	"TEZOS":             tezosSubmits,
	"TEZOST":            tezosSubmits,
	"TRX":               tronSubmits,
	"TRXN":              tronSubmits,
	"TRXT":              tronSubmits,
}

// restWriteTxHash is the hash of the transaction a REST submit to path on chainID sends in body, by
// the chain's formula. ok is false when the chain has no formula for path, or body carries no
// transaction the formula can read.
func restWriteTxHash(chainID, path string, body []byte) (hash string, ok bool) {
	path = "/" + strings.TrimPrefix(path, "/")
	if path == cosmosRESTSubmitPath {
		if _, listed := cosmosRESTChains[chainID]; !listed {
			return "", false
		}
		return cosmosTxBytesHash(body)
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
// got, names (restReplyNamedTxHash), and where it names none, the hash the chain's formula computes
// from the request (restRequestTxHash). reply is nil when the client got none from a node. relay_end
// and a write's stated verdict (writeTxHash) both name this hash for the same reply. relay_end also
// reads a write no copy served by its copies' answers (relayEnd.readFailedRESTWriteTxHash); a verdict
// that should name the same hash passes the answer that names it.
func restSubmitTxHash(chainID string, protocolMessage chainlib.ProtocolMessage, reply []byte) string {
	if hash := restReplyNamedTxHash(chainID, protocolMessage, reply); hash != "" {
		return hash
	}
	return restRequestTxHash(chainID, protocolMessage)
}

// restReplyNamedTxHash is the hash the answer reply, to the REST submit protocolMessage carries, names:
// a Cosmos SDK tx_response's txhash on any chain, or the chain's reader (restReplyTxHash). Each reads
// a field its node software computes, never one it echoes from the request. It is "" for an answer
// that names none, and for one over relayEndTxReplyLimit: a submit's answer is small. reply may be a
// failed copy's answer (relayEnd.readFailedRESTWriteTxHash): Horizon names the transaction in its
// timeout problem.
func restReplyNamedTxHash(chainID string, protocolMessage chainlib.ProtocolMessage, reply []byte) string {
	if protocolMessage == nil || len(reply) == 0 || len(reply) > relayEndTxReplyLimit {
		return ""
	}
	api := protocolMessage.GetApi()
	if api == nil {
		return ""
	}
	if _, submit := cosmosTxSubmitMethods[strings.TrimPrefix(api.Name, "/")]; submit {
		if _, hash, _ := cosmosTxOutcome(reply); isCosmosTxHash(hash) {
			return hash
		}
	}
	return restReplyTxHash(chainID, api.Name, reply)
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
// transaction's bytes, in uppercase hex. The body is {"tx_bytes": "<base64>", "mode": …}, read as the
// SDK's REST gateway reads it (gogoproto jsonpb): the field's camelCase name, txBytes, wherever the
// body writes it, and its proto name, tx_bytes, otherwise. A transaction Celestia's node would unwrap
// names none (cosmosTxMayBeWrapped).
func cosmosTxBytesHash(body []byte) (string, bool) {
	txBytes, found := jsonStringField(body, "txBytes")
	if !found {
		if _, written := jsonRawField(body, "txBytes"); written {
			return "", false // txBytes is there, and no string: the gateway reads it, not tx_bytes
		}
		txBytes, found = jsonStringField(body, "tx_bytes")
	}
	if !found || txBytes == "" {
		return "", false
	}
	tx, err := base64.StdEncoding.DecodeString(txBytes)
	if err != nil || len(tx) == 0 || cosmosTxMayBeWrapped(tx) {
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
// A transaction envelope and a fee-bump envelope are read; a fee-bump's hash is its own fee-bump
// transaction's, which wraps the inner one. The legacy v0 envelope is not read.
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
	if envelopeType != stellarEnvelopeTypeTx && envelopeType != stellarEnvelopeTypeTxFeeBump {
		return "", false
	}
	end, ok := stellarSignaturesStart(envelope)
	if !ok {
		return "", false
	}
	payload := make([]byte, 0, len(networkID)+end)
	payload = append(payload, networkID[:]...)
	payload = append(payload, envelope[:4]...) // the envelope's type is the payload's tag too
	payload = append(payload, envelope[4:end]...)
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
