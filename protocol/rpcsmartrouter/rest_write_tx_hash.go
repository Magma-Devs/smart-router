package rpcsmartrouter

import (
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

// A REST write's transaction hash is computed from the request, by its chain's formula (MAG-5257;
// Part I R-L; Part V section 5, "Transaction hash"), so a write whose outcome is unknown can name the
// transaction the client looks up before it signs anything new. A chain whose submit has no formula
// here names none.
//
// The formulas are keyed by chain ID and the submit's path as the spec names it. Cosmos SDK's
// broadcast path is the one exception: the path is the node software's own, and every chain that
// serves it hashes a transaction as CometBFT does, so it is read on any chain. Celestia's node,
// which hashes the transaction inside a blob transaction instead, gets no hash for one
// (cosmosTxMayBeWrapped).
//
// A wrong hash is worse than none: a client told to look up a hash that names nothing signs again.
// So a formula names a hash only for a body the node reads as the same transaction: a JSON field is
// read by its exact key, as the node reads it, never by Go's case-insensitive match, and a body with
// bytes the node would drop or rewrite names none.

// restTxFormula is one submit's formula: the hash of the transaction body carries, written as the
// chain writes it, and false when body carries none the formula can read.
type restTxFormula func(body []byte) (hash string, ok bool)

// cosmosRESTSubmitPath is Cosmos SDK's broadcast path.
const cosmosRESTSubmitPath = "/cosmos/tx/v1beta1/txs"

// The networks' passphrases, from which a Stellar transaction's hash starts. Each chain's spec
// checks its nodes report the same one.
const (
	stellarMainnetPassphrase = "Public Global Stellar Network ; September 2015"
	stellarTestnetPassphrase = "Test SDF Network ; September 2015"
)

// substrateSidecarSubmits is Substrate API Sidecar's submit to the chain itself. Its /rc/transaction,
// a submit to the relay chain the Asset Hub follows, has no formula: no relay chain extrinsic has been
// checked against it.
var substrateSidecarSubmits = map[string]restTxFormula{"/transaction": substrateExtrinsicHash}

var (
	stellarMainnetSubmits = stellarSubmits(stellarMainnetPassphrase)
	stellarTestnetSubmits = stellarSubmits(stellarTestnetPassphrase)
	cardanoSubmits        = map[string]restTxFormula{"/tx/submit": cardanoTxHash}
	tezosSubmits          = map[string]restTxFormula{"/injection/operation": tezosOperationHash}
	// java-tron's broadcasttransaction builds the transaction from its raw_data in JSON, so the
	// body's raw_data_hex and txID are the client's claims: it has no formula, and relay_end reads the
	// txid java-tron's reply carries (tronReplyTxID).
	tronSubmits = map[string]restTxFormula{"/wallet/broadcasthex": tronBroadcastHexTxID}
)

// restWriteTxFormulas are the REST submits with a formula, by chain ID and then by path.
var restWriteTxFormulas = map[string]map[string]restTxFormula{
	"POLKADOTASSETHUB":  substrateSidecarSubmits,
	"POLKADOTASSETHUBT": substrateSidecarSubmits,
	"KUSAMAASSETHUBT":   substrateSidecarSubmits, // Westend Asset Hub, as POLKADOTASSETHUBT is
	"XLM":               stellarMainnetSubmits,
	"XLMT":              stellarTestnetSubmits,
	"CARDANO":           cardanoSubmits,
	"CARDANOT":          cardanoSubmits,
	"TEZOS":             tezosSubmits,
	"TEZOST":            tezosSubmits,
	"TRX":               tronSubmits,
	"TRXN":              tronSubmits,
	"TRXT":              tronSubmits,
	"POLYMESH":          substrateSidecarSubmits,
}

// restWriteTxHash is the hash of the transaction a REST submit to path on chainID sends in body, by
// the chain's formula. ok is false when the chain has no formula for path, or body carries no
// transaction the formula can read; the reply then names no hash.
func restWriteTxHash(chainID, path string, body []byte) (hash string, ok bool) {
	path = "/" + strings.TrimPrefix(path, "/")
	if path == cosmosRESTSubmitPath {
		return cosmosTxBytesHash(body)
	}
	formula, found := restWriteTxFormulas[chainID][path]
	if !found {
		return "", false
	}
	return formula(body)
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
	var fields map[string]json.RawMessage
	if json.Unmarshal(body, &fields) != nil {
		return "", false
	}
	raw, found := fields[key]
	if !found {
		return "", false
	}
	var value string
	if json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	return value, true
}

// substrateExtrinsicHash is a Substrate extrinsic's hash, as Sidecar's submit answers it:
// BLAKE2b-256 of the extrinsic's bytes, 0x-hex. The body is {"tx": "0x…"}, the extrinsic in 0x-hex.
//
// Sidecar decodes the extrinsic and submits it encoded again, so bytes past the length its SCALE
// prefix gives are dropped, and a prefix longer than it needs is written short. A hash is named only
// when the prefix is in its shortest form and gives exactly the bytes that follow it.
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
// transaction's bytes, in uppercase hex. The body is {"tx_bytes": "<base64>", "mode": …}. A
// transaction Celestia's node would unwrap names none (cosmosTxMayBeWrapped).
func cosmosTxBytesHash(body []byte) (string, bool) {
	txBytes, found := jsonStringField(body, "tx_bytes")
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
func stellarSubmits(passphrase string) map[string]restTxFormula {
	networkID := sha256.Sum256([]byte(passphrase))
	formula := func(body []byte) (string, bool) {
		return stellarTxHash(networkID, body)
	}
	return map[string]restTxFormula{"/transactions": formula, "/transactions_async": formula}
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
// Transaction in protobuf, whose raw_data is field 1.
func tronBroadcastHexTxID(body []byte) (string, bool) {
	transactionHex, found := jsonStringField(body, "transaction")
	if !found {
		return "", false
	}
	transaction, err := hex.DecodeString(transactionHex)
	if err != nil || len(transaction) == 0 {
		return "", false
	}
	rawData, found := protoWireBytesField(transaction, 1)
	if !found || len(rawData) == 0 {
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
		return cborIndefiniteEnd(data, offset, depth, major)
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
