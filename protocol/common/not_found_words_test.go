package common

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-6332: a request that itself carries the words of a row that reads a not-found settles no held
// strike, since a node may quote the request in its own error. The words are read as a node reads
// the request: JSON's escapes and a url's escapes read, in any case.
func TestRequestCarriesNotFoundWords(t *testing.T) {
	const (
		solanaGetBlock     = `{"jsonrpc":"2.0","id":7,"method":"getBlock","params":[397535724,{"encoding":"json"}]}`
		bitcoindGetRawTx   = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}`
		solanaWords        = `{"jsonrpc":"2.0","id":7,"method":"getBlock","params":[397535724,{"encoding":"Slot 1 was skipped, or missing in long-term storage"}]}`
		solanaWordsEscaped = `{"jsonrpc":"2.0","id":7,"method":"getBlock","params":[397535724,{"encoding":"missing in long\u002dterm storage"}]}`
		solanaWordsUpper   = `{"jsonrpc":"2.0","id":7,"method":"getBlock","params":[397535724,{"encoding":"MISSING IN LONG-TERM STORAGE"}]}`
		bitcoindNoSuch     = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["No such mempool or blockchain transaction"]}`
		bitcoindBlock      = `{"jsonrpc":"1.0","id":"rf","method":"getblock","params":["Block not found"]}`
	)
	for _, tc := range []struct {
		name    string
		chainID string
		body    string
		apiURL  string
		carries bool
	}{
		{"a Solana read", "SOLANA", solanaGetBlock, "", false},
		{"a Solana read carrying -32009's words", "SOLANA", solanaWords, "", true},
		{"the words behind a JSON escape", "SOLANA", solanaWordsEscaped, "", true},
		{"the words in another case", "SOLANA", solanaWordsUpper, "", true},
		{"the words in a url path, escaped", "SOLANA", "", "/v1/missing%20in%20long-term%20storage", true},
		{"the words in a url query, escaped", "SOLANA", "", "/v1/block?note=missing+in+long-term+storage", true},
		{"a bitcoind read", "BTC", bitcoindGetRawTx, "", false},
		{"a bitcoind read carrying -5's transaction not-found words", "BTC", bitcoindNoSuch, "", true},
		{"a bitcoind read carrying -5's block not-found words", "BTC", bitcoindBlock, "", true},
		{"a bitcoind read carrying a block not-found regex row's words", "BTC", `{"jsonrpc":"1.0","id":"rf","method":"getblock","params":["Block #42 not found"]}`, "", true},
		// The -5 rows read bitcoind's sentence where it opens a message (MAG-6412), so each string of
		// the request is read as a message that may open with it: words after other words in a string
		// are no reply's opening.
		{"a bitcoind read carrying -5's words in an output address", "BTC", `{"jsonrpc":"1.0","id":"rf","method":"createrawtransaction","params":[[],{"No such mempool or blockchain transaction":0.1}]}`, "", true},
		{"a bitcoind read carrying -5's words after other words", "BTC", `{"jsonrpc":"1.0","id":"rf","method":"createrawtransaction","params":[[],{"bc1q no such mempool or blockchain transaction":0.1}]}`, "", false},
		{"Solana's words on a Bitcoin chain", "BTC", solanaWords, "", false},
		{"bitcoind's words on a Solana chain", "SOLANA", bitcoindNoSuch, "", false},
		{"either's words on an EVM chain, which has no not-found row", "ETH1", solanaWords + bitcoindNoSuch, "", false},
		{"an empty request", "SOLANA", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.carries, RequestCarriesNotFoundWords(tc.chainID, RequestWords([]byte(tc.body), tc.apiURL)))
		})
	}
}

// A chain's spec rows that read a not-found are read too, at every stage, so their words count from
// the moment the rows act: a row's contains in any case and its regex as written, as errorRowMatches
// reads them. A row whose verdict is no not-found, and a disabled row, are not.
func TestRequestCarriesNotFoundWords_SpecRows(t *testing.T) {
	const chainID = "NOTFOUNDWORDSTEST"
	t.Cleanup(func() { RegisterChainErrorPolicy(chainID, nil) })
	rows := []*spectypes.ErrorRow{
		{ID: "wordstest.not_held", Code: json.RawMessage(`-40010`), Contains: "Ledger Entry Not Held", Error: "WORDSTEST_NOT_HELD", Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound},
		{ID: "wordstest.gone", Code: json.RawMessage(`-40011`), Regex: `entry #\d+ is gone`, Error: RouterErrorChainSolanaMissingLongTerm.Name},
		{ID: "wordstest.pruned", Code: json.RawMessage(`-40012`), Contains: "entry pruned", Error: "WORDSTEST_PRUNED", Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonPruned},
		{ID: "wordstest.withdrawn", Code: json.RawMessage(`-40013`), Contains: "entry withdrawn", Error: "WORDSTEST_NOT_HELD", Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound, Disabled: true},
	}
	policy := NewChainErrorPolicy(chainID, &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}, true)
	require.NotNil(t, policy, "setup: the rows make a policy")
	RegisterChainErrorPolicy(chainID, policy)
	for request, carries := range map[string]bool{
		`{"params":["ledger entry not held"]}`: true,
		`{"params":["entry #42 is gone"]}`:     true,
		`{"params":["entry pruned"]}`:          false,
		`{"params":["entry withdrawn"]}`:       false,
		`{"params":["entry 42"]}`:              false,
	} {
		require.Equal(t, carries, RequestCarriesNotFoundWords(chainID, RequestWords([]byte(request), "")), request)
	}
	RegisterChainErrorPolicy(chainID, nil)
	require.False(t, RequestCarriesNotFoundWords(chainID, `{"params":["ledger entry not held"]}`), "setup: the words are the policy's")
}

// Every row of the router's tables that reads a not-found the not-found rule treats as the answer is
// read by RequestCarriesNotFoundWords: by its code alone, so it has no words, or by a matcher whose
// words it reads. A row of a new kind of matcher fails here until rowWordsIn reads it.
func TestRequestCarriesNotFoundWords_ReadsEveryNotFoundRow(t *testing.T) {
	families := map[ChainFamily]bool{ChainFamilyXRP: true}
	for family := range chainErrorMappings {
		families[family] = true
	}
	for family := range chainInterfaceErrorMappings {
		families[family] = true
	}
	read := 0
	for family := range families {
		for _, mapping := range notFoundRowsOf(family) {
			matcher := mapping.Matcher
			for {
				if scoped, ok := matcher.(familyScopedMatcher); ok {
					matcher = scoped.ErrorMatcher
					continue
				}
				if scoped, ok := matcher.(evmJSONRPCScopedMatcher); ok {
					matcher = scoped.ErrorMatcher
					continue
				}
				break
			}
			switch matcher.(type) {
			case codeEqualsMatcher, codeInRangeMatcher:
			case messageContainsMatcher, codeAndMessageMatcher, messageRegexMatcher, codeAndMessageRegexMatcher, cometBFTInternalErrorMatcher:
				read++
			default:
				t.Errorf("%s: %s's row has a %T, which rowWordsIn does not read", family, mapping.RouterError.Name, matcher)
			}
		}
	}
	require.Positive(t, read, "setup: the families' not-found rows include rows read by their words")
}
