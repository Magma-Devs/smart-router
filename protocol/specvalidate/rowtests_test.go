package specvalidate

import (
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

const rowTestSource = "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"

// rowTestSpec is an enabled spec serving interfaces, importing imports, with errors as its section.
func rowTestSpec(index, imports, errors string, interfaces ...string) string {
	if len(interfaces) == 0 {
		interfaces = []string{"jsonrpc"}
	}
	var collections []string
	for _, apiInterface := range interfaces {
		collections = append(collections, `{"enabled": true, "collection_data": {"api_interface": "`+apiInterface+`"}}`)
	}
	raw := `{"index": "` + index + `", "enabled": true, "imports": [` + imports + `], "api_collections": [` + strings.Join(collections, ", ") + `]`
	if errors != "" {
		raw += `, "errors": ` + errors
	}
	return raw + `}`
}

// rows is a section of rows, each a JSON object without its source, which every row gets.
func rows(objects ...string) string {
	withSource := make([]string, 0, len(objects))
	for _, object := range objects {
		withSource = append(withSource, strings.TrimSuffix(object, "}")+`, "source": "`+rowTestSource+`"}`)
	}
	return `{"schema_version": 1, "rows": [` + strings.Join(withSource, ", ") + `]}`
}

// rowResult is the result for one row on one chain, failing the test when there isn't exactly one.
func rowResult(t *testing.T, results []RowTestResult, chain, row string) RowTestResult {
	t.Helper()
	var found []RowTestResult
	for _, result := range results {
		if result.Chain == chain && result.Row == row {
			found = append(found, result)
		}
	}
	require.Len(t, found, 1, "%s %s", chain, row)
	return found[0]
}

func runRowTests(t *testing.T, specs map[string]spectypes.Spec) []RowTestResult {
	t.Helper()
	for _, chain := range RowTestChains(specs) {
		require.False(t, Chain(specs, chain).Fallback(), "%s: a test catalog the boot check refuses tests nothing: %v", chain, Chain(specs, chain).Findings)
	}
	return RowTests(specs, RowTestChains(specs))
}

// Each regex alternative, as the spec wrote it, gets a positive reply the row wins and a near-miss
// it doesn't, each recording what the chain's policy did with it.
func TestRowTests_APositiveReplyAndANearMissPerRegexAlternative(t *testing.T) {
	specs := catalog(t, rowTestSpec("ALTS", "", rows(
		`{"id": "solana.not_ready", "interface": "jsonrpc", "scope": "read", "regex": "^(?:notReady|notReadyYet|noNetwork)\\b", "error": "CHAIN_SOLANA_NOT_READY", "class": "C5"}`,
	)))
	result := rowResult(t, runRowTests(t, specs), "ALTS", "solana.not_ready")
	require.Empty(t, result.Problems)
	require.Equal(t, "ALTS", result.DeclaredIn)
	require.Equal(t, rowTestSource, result.Source)

	var alternatives []string
	for _, c := range result.Cases {
		if c.Kind == RowCasePositive {
			alternatives = append(alternatives, c.Alternative)
			require.True(t, c.Wins, "alternative %s", c.Alternative)
			require.Equal(t, "spec_row", c.Outcome.Stage)
			require.Equal(t, "solana.not_ready", c.Outcome.Row)
			require.Equal(t, "CHAIN_SOLANA_NOT_READY", c.Outcome.Verdict)
			require.Equal(t, "C5", c.Outcome.Class)
			require.Regexp(t, regexp.MustCompile(`^(?:notReady|notReadyYet|noNetwork)\b`), c.Reply.Text)
			continue
		}
		require.Equal(t, RowCaseNearMiss, c.Kind)
		require.False(t, c.Wins, "a near-miss the row reads is no near-miss")
		require.NotEqual(t, "solana.not_ready", c.Outcome.Row)
	}
	require.Equal(t, []string{"notReady", "notReadyYet", "noNetwork"}, alternatives,
		"one case per alternative as written, though the regex parser factors notReady|notReadyYet into one branch")
	require.Len(t, result.Cases, 6)
}

// A row an earlier row of the chain always takes is unreachable, and the problem names the row that
// takes it. The earlier row passes.
func TestRowTests_ARowAnEarlierRowAlwaysTakesIsUnreachable(t *testing.T) {
	specs := catalog(t, rowTestSpec("SHADOW", "", rows(
		`{"id": "solana.blockhash", "interface": "jsonrpc", "contains": "blockhash", "error": "CHAIN_SOLANA_BLOCKHASH", "class": "C2"}`,
		`{"id": "solana.blockhash_not_found", "interface": "jsonrpc", "contains": "blockhash not found", "error": "CHAIN_SOLANA_BLOCKHASH_NOT_FOUND", "class": "C2"}`,
	)))
	results := runRowTests(t, specs)
	require.Empty(t, rowResult(t, results, "SHADOW", "solana.blockhash").Problems)
	shadowed := rowResult(t, results, "SHADOW", "solana.blockhash_not_found")
	require.Len(t, shadowed.Problems, 2, "on reads and on writes")
	require.Contains(t, shadowed.Problems[0], "unreachable jsonrpc any method, read")
	require.Contains(t, shadowed.Problems[0], "row solana.blockhash takes every form of the reply tried")
	for _, c := range shadowed.Cases {
		if c.Kind == RowCasePositive {
			require.False(t, c.Wins)
			require.Equal(t, "solana.blockhash", c.Outcome.Row)
			require.Equal(t, "CHAIN_SOLANA_BLOCKHASH", c.Outcome.Verdict)
		}
	}
}

// A row a narrower earlier row takes only part of stays reachable: the reply is tried inside other
// words too, and the row wins a form the earlier one doesn't read.
func TestRowTests_ANarrowerEarlierRowLeavesTheRowReachable(t *testing.T) {
	specs := catalog(t, rowTestSpec("PARTIAL", "", rows(
		`{"id": "solana.exact", "interface": "jsonrpc", "regex": "^blockhash not found$", "error": "CHAIN_SOLANA_EXACT", "class": "C2"}`,
		`{"id": "solana.anywhere", "interface": "jsonrpc", "contains": "blockhash not found", "error": "CHAIN_SOLANA_ANYWHERE", "class": "C2"}`,
	)))
	result := rowResult(t, runRowTests(t, specs), "PARTIAL", "solana.anywhere")
	require.Empty(t, result.Problems)
	require.Equal(t, "error: blockhash not found", result.Cases[0].Reply.Text, "the first form the row wins")
}

// The rows a chain inherits are tested in its own policy: a new row of the child runs ahead of the
// parent's and takes its replies there, while the parent's chain still reaches it. The problem
// names the spec that declares the row.
func TestRowTests_AChildsNewRowCanTakeAnInheritedRowsReplies(t *testing.T) {
	specs := catalog(t,
		rowTestSpec("PARENT", "", rows(`{"id": "solana.nonce_too_low", "interface": "jsonrpc", "contains": "nonce too low", "error": "CHAIN_SOLANA_NONCE", "class": "C2"}`)),
		rowTestSpec("CHILD", `"PARENT"`, rows(`{"id": "solana.nonce", "interface": "jsonrpc", "contains": "nonce", "error": "CHAIN_SOLANA_ANY_NONCE", "class": "C2"}`)),
	)
	results := runRowTests(t, specs)
	require.Empty(t, rowResult(t, results, "PARENT", "solana.nonce_too_low").Problems)
	inherited := rowResult(t, results, "CHILD", "solana.nonce_too_low")
	require.Equal(t, "PARENT", inherited.DeclaredIn)
	require.NotEmpty(t, inherited.Problems)
	require.Contains(t, inherited.Problems[0], "row solana.nonce takes every form")
}

// A router stage that runs ahead of the spec rows (PRD §3.2) takes a row's replies: on an XRP chain
// the router-owned XRP rows read tooBusy first (§5.5).
func TestRowTests_ARouterStageAheadOfTheRowsTakesItsReplies(t *testing.T) {
	specs := catalog(t, rowTestSpec("XRP", "", rows(
		`{"id": "xrp.too_busy", "interface": "jsonrpc", "scope": "read", "regex": "^(?:tooBusy)\\b", "error": "CHAIN_XRP_TOO_BUSY", "class": "C5"}`,
	)))
	result := rowResult(t, runRowTests(t, specs), "XRP", "xrp.too_busy")
	require.Len(t, result.Problems, 1)
	require.Contains(t, result.Problems[0], "the router decides every form of the reply tried ahead of the row")
	require.Contains(t, result.Problems[0], "stage xrp_first")
	require.Equal(t, "", result.Cases[0].Outcome.Row)
	require.Equal(t, "NODE_RATE_LIMITED", result.Cases[0].Outcome.Verdict)
}

// A code row on an interface whose replies can't carry a code (REST and gRPC carry one only through a
// shape, PRD §3.1) is a problem there and is tested where they can; a shape that points at a code
// makes it reachable.
func TestRowTests_ACodeNoReplyOnTheInterfaceCanCarry(t *testing.T) {
	row := `{"id": "solana.warmup", "interface": ["jsonrpc", "rest"], "scope": "read", "code": -28, "error": "CHAIN_SOLANA_WARMUP", "class": "C5"}`
	specs := catalog(t, rowTestSpec("CODES", "", rows(row), "jsonrpc", "rest"))
	result := rowResult(t, runRowTests(t, specs), "CODES", "solana.warmup")
	require.Len(t, result.Problems, 1)
	require.Contains(t, result.Problems[0], "rest any method, read: no reply carries its code -28")
	require.Len(t, result.Cases, 2, "the jsonrpc positive reply and near-miss")
	require.Equal(t, "jsonrpc", result.Cases[0].Interface)
	require.True(t, result.Cases[0].Wins)

	shaped := strings.TrimSuffix(rows(row), "]}") + `], "shapes": [{"id": "solana.rest_error", "interface": "rest", "code": "/code", "message": "/message", "source": "` + rowTestSource + `"}]}`
	specs = catalog(t, rowTestSpec("CODES", "", shaped, "jsonrpc", "rest"))
	result = rowResult(t, runRowTests(t, specs), "CODES", "solana.warmup")
	require.Empty(t, result.Problems)
	require.Len(t, result.Cases, 4)
	require.Equal(t, "rest", result.Cases[2].Interface)
	require.True(t, result.Cases[2].Wins)
	require.JSONEq(t, `-28`, string(result.Cases[2].Reply.Code))
}

// An inherited row on an interface the chain doesn't serve (its spec turns its parent's collection
// off) has no cases there, and no problem: it is inert. The parent, which serves it, tests it.
func TestRowTests_ARowOnAnInterfaceTheChainDoesNotServeIsSkipped(t *testing.T) {
	specs := catalog(t,
		rowTestSpec("PARENT", "", rows(`{"id": "solana.rest_only", "interface": "rest", "contains": "boom", "error": "CHAIN_SOLANA_BOOM", "class": "C5"}`), "jsonrpc", "rest"),
		`{"index": "NOREST", "enabled": true, "imports": ["PARENT"], "api_collections": [{"enabled": false, "collection_data": {"api_interface": "rest"}}]}`,
	)
	results := runRowTests(t, specs)
	result := rowResult(t, results, "NOREST", "solana.rest_only")
	require.Empty(t, result.Problems)
	require.Empty(t, result.Cases)
	require.Contains(t, result.Skipped, "serves none of the row's interfaces (rest)")
	require.NotEmpty(t, rowResult(t, results, "PARENT", "solana.rest_only").Cases)
}

// A write copy records its write verdict: a duplicate row with write took_it decides at step 2
// where the chain's write rows ship, and a read row's write is none.
func TestRowTests_RecordTheWriteVerdict(t *testing.T) {
	section := strings.TrimSuffix(rows(
		`{"id": "solana.already_processed", "interface": "jsonrpc", "scope": "write", "contains": "already been processed", "error": "CHAIN_TX_ALREADY_KNOWN", "write": "took_it"}`,
		`{"id": "solana.node_behind", "interface": "jsonrpc", "contains": "node is behind", "error": "CHAIN_SOLANA_NODE_BEHIND", "class": "C3", "reason": "behind"}`,
	), "}") + `, "write_rows": ["jsonrpc"]}`
	results := runRowTests(t, catalog(t, rowTestSpec("WRITES", "", section)))

	duplicate := rowResult(t, results, "WRITES", "solana.already_processed")
	require.Empty(t, duplicate.Problems)
	require.True(t, duplicate.Cases[0].Write)
	outcome := duplicate.Cases[0].Outcome
	require.Equal(t, "write_row", outcome.Stage, "step 2: the chain's write rows ship on jsonrpc")
	require.Equal(t, "solana.already_processed", outcome.Row)
	require.Equal(t, "CHAIN_TX_ALREADY_KNOWN", outcome.Verdict)
	require.Equal(t, "took_it", outcome.Write)

	behind := rowResult(t, results, "WRITES", "solana.node_behind")
	require.Empty(t, behind.Problems)
	var kinds []bool
	for _, c := range behind.Cases {
		if c.Kind != RowCasePositive {
			continue
		}
		kinds = append(kinds, c.Write)
		require.Equal(t, "C3", c.Outcome.Class)
		require.Equal(t, "behind", c.Outcome.Reason)
		if c.Write {
			require.Equal(t, "may_have_run", c.Outcome.Write, "a row of scope both without write may have run")
		} else {
			require.Empty(t, c.Outcome.Write, "a read has no write verdict")
		}
	}
	require.Equal(t, []bool{false, true}, kinds, "a row of scope both is tested on reads and writes")
}

// An answer row's reply is a body with its value at the row's pointer, read by the answer rows; the
// near-miss is the same body with another value there.
func TestRowTests_AnAnswerRowReadsABodyAtItsPointer(t *testing.T) {
	specs := catalog(t, rowTestSpec("ANSWERS", "", rows(
		`{"id": "solana.tx_null", "interface": "jsonrpc", "answer": true, "scope": "read", "methods": ["getTransaction"], "at": "/result", "code": null, "error": "CHAIN_SOLANA_TX_NULL", "class": "C3", "reason": "not_found"}`,
	)))
	result := rowResult(t, runRowTests(t, specs), "ANSWERS", "solana.tx_null")
	require.Empty(t, result.Problems)
	require.Len(t, result.Cases, 2)
	positive, miss := result.Cases[0], result.Cases[1]
	require.Equal(t, "getTransaction", positive.Method)
	require.JSONEq(t, `{"result": null}`, string(positive.Reply.Body))
	require.True(t, positive.Wins)
	require.Equal(t, RowTestOutcome{Stage: RowTestStageAnswer, Row: "solana.tx_null", Verdict: "CHAIN_SOLANA_TX_NULL", Class: "C3", Reason: "not_found"}, positive.Outcome)
	require.JSONEq(t, `{"result": 1}`, string(miss.Reply.Body))
	require.False(t, miss.Wins)
	require.Equal(t, RowTestOutcome{Stage: RowTestStageAnswer}, miss.Outcome, "no answer row reads it: the answer stays an answer")
}

// A chain whose policy the boot check refuses runs on the router's own rules, so it has no row tests;
// neither has a chain without rows.
func TestRowTests_NoneForARefusedPolicyOrAChainWithoutRows(t *testing.T) {
	specs := catalog(t,
		rowTestSpec("REFUSED", "", rows(`{"id": "solana.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6"}`)),
		rowTestSpec("EMPTY", "", `{"schema_version": 1, "inherit": false}`),
		rowTestSpec("BARE", "", ""),
	)
	require.True(t, Chain(specs, "REFUSED").Fallback())
	require.Empty(t, RowTests(specs, RowTestChains(specs)))
}

// A disabled spec is no chain: its rows are tested on the enabled chains that import it.
func TestRowTestChains_AreTheEnabledSpecs(t *testing.T) {
	disabled := strings.Replace(rowTestSpec("ROOT", "", rows(`{"id": "solana.a", "interface": "jsonrpc", "contains": "a", "error": "CHAIN_SOLANA_A", "class": "C5"}`)), `"enabled": true, "imports"`, `"enabled": false, "imports"`, 1)
	specs := catalog(t, disabled, rowTestSpec("LEAF", `"ROOT"`, ""))
	require.Equal(t, []string{"LEAF"}, RowTestChains(specs))
	result := rowResult(t, RowTests(specs, RowTestChains(specs)), "LEAF", "solana.a")
	require.Equal(t, "ROOT", result.DeclaredIn)
	require.Empty(t, result.Problems)
}

// Against a base, the tests run on the chains a change reaches, every importer included, and mark
// the rows that changed; a chain the change doesn't reach isn't tested.
func TestRowTestsAgainst_RunOnTheChainsAChangeReaches(t *testing.T) {
	parent := func(text string) string {
		return rowTestSpec("PARENT", "", rows(
			`{"id": "solana.a", "interface": "jsonrpc", "contains": "`+text+`", "error": "CHAIN_SOLANA_A", "class": "C5"}`,
			`{"id": "solana.b", "interface": "jsonrpc", "contains": "bee", "error": "CHAIN_SOLANA_B", "class": "C5"}`,
		))
	}
	other := rowTestSpec("OTHER", "", rows(`{"id": "solana.c", "interface": "jsonrpc", "contains": "sea", "error": "CHAIN_SOLANA_C", "class": "C5"}`))
	base := catalog(t, parent("ay"), rowTestSpec("CHILD", `"PARENT"`, ""), other)
	head := catalog(t, parent("ay ay"), rowTestSpec("CHILD", `"PARENT"`, ""), other)

	results := RowTestsAgainst(base, head)
	chains := map[string]bool{}
	for _, result := range results {
		chains[result.Chain] = true
		require.Equal(t, result.Row == "solana.a", result.Changed, "%s %s", result.Chain, result.Row)
	}
	require.Equal(t, map[string]bool{"PARENT": true, "CHILD": true}, chains)
	require.Empty(t, RowTestsAgainst(head, head), "no change, no chain to test")
}

// A change outside the errors section can change what a chain's row tests find, so -base tests that
// chain too, though its policy is the base's: a child that turns on the REST collection it had turned
// off, where its parent's code row has a reply no REST reply can carry; a testnet enabled with its
// parent's rows; a chain that now imports XRP, whose router stage reads tooBusy ahead of its row; and
// a chain whose section no longer fails the boot check's strict decoding. No row is marked changed,
// and the unchanged parent isn't tested.
func TestRowTestsAgainst_RunOnAChainWhoseTestsChangeOutsideItsPolicy(t *testing.T) {
	parent := rowTestSpec("PARENT", "", rows(
		`{"id": "solana.warmup", "interface": ["jsonrpc", "rest"], "scope": "read", "code": -28, "error": "CHAIN_SOLANA_WARMUP", "class": "C5"}`,
	), "jsonrpc", "rest")
	child := func(rest bool) string {
		return `{"index": "CHILD", "enabled": true, "imports": ["PARENT"], "api_collections": [{"enabled": ` + strconv.FormatBool(rest) + `, "collection_data": {"api_interface": "rest"}}]}`
	}
	testnet := func(enabled bool) string {
		return `{"index": "TESTNET", "enabled": ` + strconv.FormatBool(enabled) + `, "imports": ["PARENT"]}`
	}
	importer := func(imports string) string {
		return rowTestSpec("IMPORTER", imports, rows(`{"id": "xrp.too_busy", "interface": "jsonrpc", "scope": "read", "regex": "^(?:tooBusy)\\b", "error": "CHAIN_XRP_TOO_BUSY", "class": "C5"}`))
	}
	strict := func(extra string) string {
		section := strings.TrimSuffix(rows(`{"id": "solana.blockhash", "interface": "jsonrpc", "contains": "blockhash", "error": "CHAIN_SOLANA_BLOCKHASH", "class": "C2"}`), "}")
		return rowTestSpec("STRICT", "", section+extra+"}")
	}
	xrp := rowTestSpec("XRP", "", "")
	base := catalog(t, parent, child(false), testnet(false), xrp, importer(""), strict(`, "colour": "blue"`))
	head := catalog(t, parent, child(true), testnet(true), xrp, importer(`"XRP"`), strict(""))
	runRowTests(t, head)
	require.True(t, Chain(base, "STRICT").Fallback(), "the base's section has a key the strict decoding refuses")

	results := RowTestsAgainst(base, head)
	chains := map[string]bool{}
	for _, result := range results {
		chains[result.Chain] = true
		require.False(t, result.Changed, "%s %s: the policy is the base's", result.Chain, result.Row)
	}
	require.Equal(t, map[string]bool{"CHILD": true, "TESTNET": true, "IMPORTER": true, "STRICT": true}, chains)
	require.Contains(t, strings.Join(rowResult(t, results, "CHILD", "solana.warmup").Problems, "\n"), "rest any method, read: no reply carries its code -28")
	require.Empty(t, rowResult(t, RowTests(base, []string{"CHILD"}), "CHILD", "solana.warmup").Problems, "the base's child serves no rest")
	require.Contains(t, strings.Join(rowResult(t, results, "IMPORTER", "xrp.too_busy").Problems, "\n"), "stage xrp_first")
	require.Empty(t, rowResult(t, RowTests(base, []string{"IMPORTER"}), "IMPORTER", "xrp.too_busy").Problems, "the base's chain has no family")
}

// A near-miss is a reply the row doesn't read: where the first change tried is still read, as
// another alternative "internal" reads "internalJso", the next change is the near-miss.
func TestRowTests_ANearMissIsAReplyTheRowDoesNotRead(t *testing.T) {
	pattern := "internal|internalJson"
	specs := catalog(t, rowTestSpec("PREFIX", "", rows(
		`{"id": "solana.internal", "interface": "jsonrpc", "scope": "read", "regex": "`+pattern+`", "error": "CHAIN_SOLANA_INTERNAL", "class": "C5"}`,
	)))
	result := rowResult(t, runRowTests(t, specs), "PREFIX", "solana.internal")
	require.Empty(t, result.Problems)
	misses := 0
	for _, c := range result.Cases {
		if c.Kind == RowCaseNearMiss {
			misses++
			require.False(t, c.Wins)
			require.NotRegexp(t, regexp.MustCompile(pattern), c.Reply.Text)
		}
	}
	require.Equal(t, 2, misses, "one per alternative")
}

// An answer row an earlier answer row always takes is unreachable, and the problem names the row that
// takes it.
func TestRowTests_AnAnswerRowAnEarlierAnswerRowTakesIsUnreachable(t *testing.T) {
	specs := catalog(t, rowTestSpec("ANSWERS", "", rows(
		`{"id": "solana.result_null", "interface": "jsonrpc", "answer": true, "scope": "read", "methods": ["getTransaction"], "at": "/result", "code": null, "error": "CHAIN_SOLANA_RESULT_NULL", "class": "C3", "reason": "not_found"}`,
		`{"id": "solana.tx_null", "interface": "jsonrpc", "answer": true, "scope": "read", "methods": ["getTransaction"], "at": "/result", "code": null, "error": "CHAIN_SOLANA_TX_NULL", "class": "C3", "reason": "not_found"}`,
	)))
	results := runRowTests(t, specs)
	require.Empty(t, rowResult(t, results, "ANSWERS", "solana.result_null").Problems)
	shadowed := rowResult(t, results, "ANSWERS", "solana.tx_null")
	require.Len(t, shadowed.Problems, 1)
	require.Contains(t, shadowed.Problems[0], "unreachable jsonrpc getTransaction, read: row solana.result_null takes")
	require.False(t, shadowed.Cases[0].Wins)
	require.Equal(t, "solana.result_null", shadowed.Cases[0].Outcome.Row)
}

// A shape carries a code only on its own interface and methods: a REST code row whose chain's shape
// names another method, or sits on another interface, has no reply that carries its code.
func TestRowTests_AShapeCarriesACodeOnlyOnItsInterfaceAndMethods(t *testing.T) {
	row := `{"id": "solana.warmup", "interface": "rest", "scope": "read", "methods": ["GET /health"], "code": -28, "error": "CHAIN_SOLANA_WARMUP", "class": "C5"}`
	for name, shape := range map[string]string{
		"another method":    `{"id": "solana.rest_error", "interface": "rest", "methods": ["GET /status"], "code": "/code", "message": "/message", "source": "` + rowTestSource + `"}`,
		"another interface": `{"id": "solana.rpc_error", "interface": "jsonrpc", "code": "/code", "message": "/message", "source": "` + rowTestSource + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			section := strings.TrimSuffix(rows(row), "]}") + `], "shapes": [` + shape + `]}`
			result := rowResult(t, runRowTests(t, catalog(t, rowTestSpec("SHAPES", "", section, "jsonrpc", "rest"))), "SHAPES", "solana.warmup")
			require.Len(t, result.Problems, 1)
			require.Contains(t, result.Problems[0], "rest GET /health, read: no reply carries its code -28")
			require.Empty(t, result.Cases)
		})
	}
}

// On gRPC a row's status is the gRPC status by its name: a status-only row's near-miss is another
// status. A row without a status is tried under UNKNOWN and INTERNAL, so an earlier row reading
// UNKNOWN only leaves it reachable.
func TestRowTests_GRPCStatuses(t *testing.T) {
	specs := catalog(t, rowTestSpec("GRPC", "", rows(
		`{"id": "solana.unknown_boom", "interface": "grpc", "scope": "read", "status": "UNKNOWN", "contains": "boom", "error": "CHAIN_SOLANA_UNKNOWN_BOOM", "class": "C5"}`,
		`{"id": "solana.boom", "interface": "grpc", "scope": "read", "contains": "boom", "error": "CHAIN_SOLANA_BOOM", "class": "C5"}`,
		`{"id": "solana.not_found", "interface": "grpc", "scope": "read", "status": "NOT_FOUND", "error": "CHAIN_SOLANA_NOT_FOUND", "class": "C3", "reason": "not_found"}`,
	), "grpc"))
	results := runRowTests(t, specs)
	boom := rowResult(t, results, "GRPC", "solana.boom")
	require.Empty(t, boom.Problems)
	require.Equal(t, 13, boom.Cases[0].Reply.GRPCCode, "INTERNAL: the earlier row reads UNKNOWN")

	notFound := rowResult(t, results, "GRPC", "solana.not_found")
	require.Empty(t, notFound.Problems)
	require.Len(t, notFound.Cases, 2)
	require.Equal(t, 5, notFound.Cases[0].Reply.GRPCCode)
	require.True(t, notFound.Cases[0].Wins)
	miss := notFound.Cases[1]
	require.Equal(t, RowCaseNearMiss, miss.Kind)
	require.False(t, miss.Wins)
	require.NotEqual(t, 5, miss.Reply.GRPCCode, "the near-miss has another status")
	require.False(t, miss.Write, "the status changed, not the request kind")
}

// On GraphQL a row's path is the error's: a row naming a path is tried at that path. A row without a
// path is tried with and without one, so an earlier row reading errors without a path leaves it
// reachable.
func TestRowTests_GraphQLPaths(t *testing.T) {
	specs := catalog(t, rowTestSpec("GQL", "", rows(
		`{"id": "solana.boom_no_path", "interface": "graphql", "scope": "read", "path": false, "contains": "boom", "error": "CHAIN_SOLANA_BOOM_NO_PATH", "class": "C5"}`,
		`{"id": "solana.boom", "interface": "graphql", "scope": "read", "contains": "boom", "error": "CHAIN_SOLANA_BOOM", "class": "C5"}`,
		`{"id": "solana.transaction", "interface": "graphql", "scope": "read", "path": "transaction", "contains": "no such transaction", "error": "CHAIN_SOLANA_TRANSACTION", "class": "C3", "reason": "not_found"}`,
	), "graphql"))
	results := runRowTests(t, specs)
	boom := rowResult(t, results, "GQL", "solana.boom")
	require.Empty(t, boom.Problems)
	require.Equal(t, []string{rowTestField}, boom.Cases[0].Reply.Path, "the earlier row reads errors without a path")

	transaction := rowResult(t, results, "GQL", "solana.transaction")
	require.Empty(t, transaction.Problems)
	require.Len(t, transaction.Cases, 2)
	require.Equal(t, []string{"transaction"}, transaction.Cases[0].Reply.Path)
	require.True(t, transaction.Cases[0].Wins)
	require.False(t, transaction.Cases[1].Wins, "the near-miss")
}

func TestRegexAlternatives(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		want    []regexAlternative
	}{
		{"timeout", []regexAlternative{{pattern: "timeout"}}},
		{"a|bc", []regexAlternative{{"a", "a"}, {"bc", "bc"}}},
		{"(?i)a|bc", []regexAlternative{{"(?i)a", "a"}, {"(?i)bc", "bc"}}},
		{`^(?:x|yz)\b`, []regexAlternative{{`^(?:x)\b`, "x"}, {`^(?:yz)\b`, "yz"}}},
		{`(?i:a|b)c`, []regexAlternative{{"(?i:a)c", "a"}, {"(?i:b)c", "b"}}},
		{`(?P<name>a|b)`, []regexAlternative{{"(?P<name>a)", "a"}, {"(?P<name>b)", "b"}}},
		{`^(?:foo (?:x|y)|bar)$`, []regexAlternative{{`^(?:foo (?:x|y))$`, "foo (?:x|y)"}, {`^(?:bar)$`, "bar"}}},
		{`(a|b) (c|d)`, []regexAlternative{{"(a) (c|d)", "a"}, {"(b) (c|d)", "b"}, {"(a|b) (c)", "c"}, {"(a|b) (d)", "d"}}},
		{`[|]x`, []regexAlternative{{pattern: `[|]x`}}},
		{`[]|]x`, []regexAlternative{{pattern: `[]|]x`}}},
		{`[[:alpha:]|]x`, []regexAlternative{{pattern: `[[:alpha:]|]x`}}},
		{`a\|b`, []regexAlternative{{pattern: `a\|b`}}},
		{`\Qa|b\E`, []regexAlternative{{pattern: `\Qa|b\E`}}},
		{`(?i)(?:a|b)`, []regexAlternative{{"(?i)(?:a)", "a"}, {"(?i)(?:b)", "b"}}},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			got := regexAlternatives(tc.pattern)
			require.Equal(t, tc.want, got)
			whole := regexp.MustCompile(tc.pattern)
			for _, alternative := range got {
				sample, ok := regexSample(alternative.pattern)
				require.True(t, ok, alternative.pattern)
				require.True(t, regexp.MustCompile(alternative.pattern).MatchString(sample), "%q from %q", sample, alternative.pattern)
				require.True(t, whole.MatchString(sample), "an alternative's sample matches the whole pattern: %q", sample)
			}
		})
	}
}

func TestRegexSample(t *testing.T) {
	for _, pattern := range []string{
		`^(?:tefPAST_SEQ)\b`, `(?i)rate.?limit`, `\Bfoo`, `^[^"]+"x`, `\d{3,5} blocks? behind`, `^$`,
		`(?i)^node is (?:unhealthy|behind by \d+ slots)$`, `[\x{4e00}-\x{9fff}]+`,
	} {
		sample, ok := regexSample(pattern)
		require.True(t, ok, pattern)
		require.Regexp(t, regexp.MustCompile(pattern), sample)
	}
	_, ok := regexSample(`(`)
	require.False(t, ok, "a regex that doesn't compile has no sample")
}

// The near-miss changes the key the row reads: the contains text loses a letter even inside other
// words, a code moves by one, and a row matching only by method gets another method.
func TestTextNearMisses(t *testing.T) {
	misses := textNearMisses("error: Nonce Too Low (row test)", "nonce too low")
	require.Equal(t, "error: Nonce Too Lo (row test)", misses[0])
	require.Equal(t, []string{"row test"}, textNearMisses("", ""))
	require.Equal(t, "q", textNearMisses("a", "")[2], "a letter changed")
}

// The row tests predict a REST read as the router reads it (MAG-5254, common.RESTReadOnTop): a read's
// bare 409 that no row reads cannot be served here (NODE_UNRECOGNIZED_ERROR), not the REST table's
// "transaction already known", while a write's keeps the table's verdict. (A read's 401, 402 or 403
// never reaches a row: the validator refuses a row keyed on one, rule 4.3/status.)
func TestRowTests_ARESTReadIsPredictedAsTheRouterReadsIt_MAG5254(t *testing.T) {
	specs := catalog(t, rowTestSpec("RESTREADS", "", rows(
		`{"id": "solana.conflict_read", "interface": "rest", "scope": "read", "status": 409, "contains": "height conflict", "error": "CHAIN_SOLANA_CONFLICT", "class": "C5"}`,
		`{"id": "solana.conflict_write", "interface": "rest", "scope": "write", "status": 409, "contains": "height conflict", "error": "CHAIN_SOLANA_CONFLICT_WRITE", "class": "C5"}`,
	), "rest"))
	results := runRowTests(t, specs)
	for id, nearMiss := range map[string]string{
		"solana.conflict_read":  "NODE_UNRECOGNIZED_ERROR",
		"solana.conflict_write": "CHAIN_TX_ALREADY_KNOWN",
	} {
		result := rowResult(t, results, "RESTREADS", id)
		require.Empty(t, result.Problems, id)
		require.True(t, result.Cases[0].Wins, id)
		require.Equal(t, RowCaseNearMiss, result.Cases[1].Kind, id)
		require.Equal(t, 409, result.Cases[1].Reply.Status, id)
		require.Equal(t, nearMiss, result.Cases[1].Outcome.Verdict, "%s: the bare 409 the row does not read", id)
	}
}
