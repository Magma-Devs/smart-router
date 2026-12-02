package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRunReportsFindingsAndExitsOne(t *testing.T) {
	dir := t.TempDir()
	proposal := `{"proposal":{"specs":[{"index":"SOLANA","api_collections":[{"enabled":true,"collection_data":{"api_interface":"jsonrpc"}}],
		"errors":{"schema_version":1,"rows":[{"id":"solana.a","interface":"jsonrpc","code":1,"error":"NODE_RATE_LIMITED","source":"https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}}]}}`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "solana.json"), []byte(proposal), 0o600))
	var stdout, stderr bytes.Buffer
	require.Equal(t, 1, run([]string{"-json", dir}, &stdout, &stderr), stderr.String())
	var findings []map[string]string
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &findings))
	require.Len(t, findings, 1)
	require.Equal(t, "4.2/error", findings[0]["rule"])
	require.Equal(t, "rule_violation", findings[0]["reason"])
}

func TestRunOnTheBundledSpecsIsClean(t *testing.T) {
	var stdout, stderr bytes.Buffer
	require.Equal(t, 0, run([]string{"../../specs"}, &stdout, &stderr), stdout.String()+stderr.String())
}

// The CLI over a spec that carries an errors section: clean exits 0, and the same section with a
// row its verdict's registered class contradicts exits 1.
func TestRunOnAFixtureSection(t *testing.T) {
	var stdout, stderr bytes.Buffer
	require.Equal(t, 0, run([]string{"../../protocol/specvalidate/testdata/specs"}, &stdout, &stderr), stdout.String()+stderr.String())
	fixture, err := os.ReadFile("../../protocol/specvalidate/testdata/specs/solana.json")
	require.NoError(t, err)
	dir := t.TempDir()
	broken := bytes.Replace(fixture, []byte(`"error": "NODE_SOLANA_UNHEALTHY", "class": "C5"`), []byte(`"error": "NODE_SOLANA_UNHEALTHY", "class": "C2"`), 1)
	require.NotEqual(t, fixture, broken)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "solana.json"), broken, 0o600))
	stdout.Reset()
	require.Equal(t, 1, run([]string{dir}, &stdout, &stderr), stderr.String())
	require.Contains(t, stdout.String(), "4.1/class")
}

func TestRunOnAPathThatIsNotThereExitsTwo(t *testing.T) {
	var stdout, stderr bytes.Buffer
	require.Equal(t, 2, run([]string{filepath.Join(t.TempDir(), "missing")}, &stdout, &stderr))
}

// PRD §4.5: the table lava-specs' stateful check reads.
func TestWriteMethodsExportsTheLocksTable(t *testing.T) {
	var stdout, stderr bytes.Buffer
	require.Equal(t, 0, run([]string{"write-methods"}, &stdout, &stderr))
	var methods []struct{ Interface, Name string }
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &methods))
	require.Contains(t, methods, struct{ Interface, Name string }{"jsonrpc", "eth_sendRawTransaction"})
}
