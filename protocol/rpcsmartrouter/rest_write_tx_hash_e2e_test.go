package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// T4 of MAG-5257, end to end (MAG-6266): a REST write on a chain with a hash formula goes through the
// real REST listener, the real router and the real direct sender to httptest upstreams, and the
// client's Router-Tx-Hash equals the hash of the chain's real transaction, the vector
// rest_write_tx_hash_test.go checks the formula against. On an unknown outcome the reply's sentence
// names it, and so does its error.data.tx_hash. The rejected and not-sent replies carry it too. The
// request crosses the listener as the client wrote it: a JSON body (Cosmos SDK's broadcast) and a
// form (Horizon's submit), whose escaped base64 the hash is read from.

// restTxHashWrite is one chain's REST submit, its body a real transaction's, and that transaction's
// hash.
type restTxHashWrite struct {
	iface failedReplyInterface
	hash  string
	// unknownBody is a 503 the chain's node writes, naming no hash.
	unknownBody string
}

// restTxHashWrites are the chains this file sends a real transaction on: COSMOSHUB, from the bundled
// specs, and Stellar mainnet (XLM), whose spec the router's image does not carry, so the test serves
// its submit from a spec of its own.
func restTxHashWrites() []restTxHashWrite {
	cosmos := writeIface("cosmos hub", "COSMOSHUB", spectypes.APIInterfaceRest, http.MethodPost, "/cosmos/tx/v1beta1/txs",
		restTxCosmosBody(restTxCosmosHubTxBytes))
	cosmos.jsonRpcShape, cosmos.restShape = false, true

	stellar := failedReplyInterface{
		name: "stellar mainnet", chainID: "XLM", apiInterface: spectypes.APIInterfaceRest,
		method: http.MethodPost, path: "/transactions", body: restTxStellarForm(restTxStellarMainnetTxEnvelope),
		restShape: true,
		headers:   map[string]string{"Content-Type": "application/x-www-form-urlencoded"},
		parser:    stellarSubmitParser,
	}
	return []restTxHashWrite{
		{iface: cosmos, hash: restTxCosmosHubHash, unknownBody: `{"code":14,"message":"service unavailable","details":[]}`},
		{iface: stellar, hash: restTxStellarMainnetTxHash, unknownBody: `{"type":"https://stellar.org/horizon-errors/timeout","title":"Timeout","status":503,"extras":{"tx_status":"TRY_AGAIN_LATER"}}`},
	}
}

// stellarSubmitParser serves XLM's Horizon submit, POST /transactions, a write sent to every
// provider, with a write window short enough for a test that waits out a copy that never answers.
func stellarSubmitParser(t *testing.T) chainlib.ChainParser {
	t.Helper()
	parser, err := chainlib.NewRestChainParser()
	require.NoError(t, err)
	parser.SetSpec(spectypes.Spec{
		Index: "XLM", Name: "stellar mainnet", Enabled: true,
		AverageBlockTime: 50, AllowedBlockLagForQosSync: 2, BlocksInFinalizationProof: 1,
		ApiCollections: []*spectypes.ApiCollection{{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodPost},
			Apis: []*spectypes.Api{{
				Enabled: true, Name: "/transactions", ComputeUnits: 10,
				BlockParsing: spectypes.BlockParser{ParserArg: []string{"latest"}, ParserFunc: spectypes.PARSER_FUNC_DEFAULT},
				Category:     spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS, HangingApi: true},
			}},
		}},
	})
	return parser
}

// requireRESTWriteReplyNamesTheHash asserts the router's own reply to a REST write names hash: in
// Router-Tx-Hash and in error.data.tx_hash, beside the outcome, Router-Write-Outcome and the guid
// Router-Guid carries. It returns the reply.
func requireRESTWriteReplyNamesTheHash(t *testing.T, read failedReplyClientRead, status int, code chainlib.RouterReplyCode, outcome, hash string) restRouterWriteReply {
	t.Helper()
	require.Equal(t, status, read.status, "body=%s", read.body)
	var reply restRouterWriteReply
	require.NoError(t, json.Unmarshal([]byte(read.body), &reply), read.body)
	require.Equal(t, code.Name, reply.Error.Code, read.body)
	require.Equal(t, outcome, reply.Error.Data["write_outcome"])
	require.Equal(t, outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	require.Equal(t, hash, read.header.Get(common.TX_HASH_HEADER_NAME), "the client's Router-Tx-Hash is the chain's hash of its transaction")
	require.Equal(t, hash, reply.Error.Data["tx_hash"], "the reply's tx_hash is Router-Tx-Hash")
	require.NotEmpty(t, read.guid)
	require.Equal(t, read.guid, reply.Error.Data["guid"])
	return reply
}

func TestRESTWrite_TheClientsTxHashIsTheChainsHashOfItsTransaction(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, write := range restTxHashWrites() {
		t.Run(write.iface.name, func(t *testing.T) {
			t.Run("unknown: every copy answered 503", func(t *testing.T) {
				var first, second atomic.Int32
				read := startFailedReplyRouter(t, write.iface,
					countingRESTUpstream(t, http.StatusServiceUnavailable, write.unknownBody, "application/json", 0, &first),
					countingRESTUpstream(t, http.StatusServiceUnavailable, write.unknownBody, "application/json", 0, &second))()
				reply := requireRESTWriteReplyNamesTheHash(t, read, http.StatusInternalServerError, chainlib.RouterReplyOutcomeUnknown, writeOutcomeUnknown, write.hash)
				require.Equal(t, unknownWriteMessage(write.hash), reply.Error.Message, "Part I's sentence, naming the hash")
				require.Contains(t, reply.Error.Message, write.hash)
				requireSentOnce(t, []*atomic.Int32{&first, &second})
			})
			t.Run("unknown: a copy never answered", func(t *testing.T) {
				var answered, silent atomic.Int32
				read := startFailedReplyRouter(t, write.iface,
					countingRESTUpstream(t, http.StatusServiceUnavailable, write.unknownBody, "application/json", 0, &answered),
					hangingUpstream(t, &silent))()
				reply := requireRESTWriteReplyNamesTheHash(t, read, http.StatusInternalServerError, chainlib.RouterReplyOutcomeUnknown, writeOutcomeUnknown, write.hash)
				require.Equal(t, unknownWriteMessage(write.hash), reply.Error.Message)
			})
			t.Run("not sent: every port refused", func(t *testing.T) {
				read := startFailedReplyRouter(t, write.iface, refusingUpstream(t), refusingUpstream(t))()
				reply := requireRESTWriteReplyNamesTheHash(t, read, http.StatusBadGateway, chainlib.RouterReplyNoProviderAnswer, writeOutcomeNotSent, write.hash)
				require.Equal(t, noProviderAnswerNotSentMessage, reply.Error.Message)
			})
			t.Run("rejected: every copy answered 403", func(t *testing.T) {
				const refused = `{"message":"refused"}`
				read := startFailedReplyRouter(t, write.iface,
					answeringUpstream(t, http.StatusForbidden, refused, "application/json"),
					answeringUpstream(t, http.StatusForbidden, refused, "application/json"))()
				require.Equal(t, http.StatusForbidden, read.status, read.body)
				require.JSONEq(t, refused, read.body, "the node's refusal as it came")
				require.Equal(t, writeOutcomeRejected, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
				require.Equal(t, write.hash, read.header.Get(common.TX_HASH_HEADER_NAME))
			})
		})
	}
}
