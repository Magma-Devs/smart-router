package common

import "regexp"

// cometBFTRelayedSentence matches a CometBFT sentence as a Cosmos SDK node hands it on through its
// gRPC services, under one of codes: the gRPC status code, or on REST the HTTP status the gRPC
// gateway answers it with (500 for both Unknown and Internal). The SDK returns the CometBFT client's
// error as it got it, so the sentence is at the start of the message: as CometBFT wrote it from the
// in-process client, or behind the HTTP client's "error in json rpc client, ..." wrapper and the
// "RPC error -32603 - Internal error: " it writes ahead of an internal error's data (rpc/jsonrpc in
// v0.37, v0.38 and v1.0). GetTxsEvent writes "failed to search for txs: " first (cosmos-sdk
// x/auth/tx, v0.50 and v0.53). The optional "HTTP <status>: " and "rpc error: code = <code> desc = "
// are what restNodeSentence allows as well.
//
// A sentence elsewhere in the message, inside a quote of the caller's request or an application's
// text, does not read as the node's.
func cometBFTRelayedSentence(sentence string, codes ...int) ErrorMatcher {
	return cometBFTRelayedSentenceMatcher{
		re: regexp.MustCompile(`^(?:HTTP \d+: )?(?:rpc error: code = [A-Za-z]+ desc = )?(?:failed to search for txs: )?` +
			`(?:error in json rpc client, with http response metadata: \(Status: [^)]*\)\. RPC error -32603 - Internal error: )?` + sentence),
		codes: codes,
	}
}

type cometBFTRelayedSentenceMatcher struct {
	re    *regexp.Regexp
	codes []int
}

func (m cometBFTRelayedSentenceMatcher) Matches(errorCode int, errorMessage string) bool {
	for _, code := range m.codes {
		if code == errorCode {
			return m.re.MatchString(errorMessage)
		}
	}
	return false
}

// The CometBFT sentences that reach a Cosmos SDK node's gRPC and REST interfaces: a transaction
// lookup or search on a node whose transaction index is switched off or is the psql indexer, which
// serves neither (GetTx, GetTxsEvent), and the validator set of a height the node holds no set for
// (GetValidatorSetByHeight). The verdicts are those of the Tendermint RPC rows (error_classifier.go):
// another node may have a kv index, or hold that height's set, so the request is asked elsewhere and
// no endpoint is blamed. The other configuration answers the Tendermint rows read (block search,
// ABCI results, consensus params, genesis) are not served through the SDK's gRPC services.
const (
	cometBFTTxIndexingDisabled = `(?:transaction indexing is disabled|the TxIndexer\.(?:Get|Search) method is not supported)`
	cometBFTNoValidatorSet     = `could not find validator set for height #\d+`
)

// cometBFTRelayedGRPCRows read them under the status the SDK answers with: Unknown (2) for an error
// it returns as it got it, Internal (13) where it wraps one (GetTxsEvent).
var cometBFTRelayedGRPCRows = []errorMapping{
	{cometBFTRelayedSentence(cometBFTTxIndexingDisabled, 2, 13), RouterErrorNodeMethodNotSupported},
	{cometBFTRelayedSentence(cometBFTNoValidatorSet, 2, 13), RouterErrorChainDataNotAvailable},
}

// cometBFTRelayedRESTRows read them under the gRPC gateway's 500.
var cometBFTRelayedRESTRows = []errorMapping{
	{cometBFTRelayedSentence(cometBFTTxIndexingDisabled, 500), RouterErrorNodeMethodNotSupported},
	{cometBFTRelayedSentence(cometBFTNoValidatorSet, 500), RouterErrorChainDataNotAvailable},
}
