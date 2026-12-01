package keeper

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

const specSourceTestCommit = "5f5ed0b18c89ac5698847daa4e04e259920447fd"

func writeSpecSourceFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, contents := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o600))
	}
	return dir
}

// A bundled folder: its SPEC_COMMIT names the commit, a file that fails is named beside the ones that
// loaded, and compatibility.json, which holds no spec, is no failure (MAG-5601).
func TestLoadSpecSource_AFolderNamesItsCommitItsFilesAndAFailedOne(t *testing.T) {
	dir := writeSpecSourceFiles(t, map[string]string{
		SpecCommitFile:       specSourceTestCommit + "\n",
		"solana.json":        `{"proposal": {"specs": [{"index": "SOLANA"}, {"index": "SOLANAT"}]}}`,
		"ethereum.json":      `{"proposal": {"specs": [`,
		"compatibility.json": `{"schema_versions": {"1": {"min_router": "v1.8.0"}}}`,
		"README.md":          "not a spec",
	})

	source, err := LoadSpecSource(dir)
	require.NoError(t, err)
	require.Equal(t, specSourceTestCommit, source.Commit)
	require.Equal(t, []string{"ethereum.json"}, source.FailedFiles)
	require.Equal(t, []string{"SOLANA", "SOLANAT"}, source.FileChains["solana.json"])
	require.ElementsMatch(t, []string{"SOLANA", "SOLANAT"}, keysOf(source.Specs))
}

// A folder without SPEC_COMMIT names no commit; the router reports "unknown" for it (PRD §6).
func TestLoadSpecSource_AFolderWithoutSpecCommitNamesNone(t *testing.T) {
	dir := writeSpecSourceFiles(t, map[string]string{"solana.json": `{"proposal": {"specs": [{"index": "SOLANA"}]}}`})

	source, err := LoadSpecSource(dir)
	require.NoError(t, err)
	require.Empty(t, source.Commit)
}

// A SPEC_COMMIT that names no commit is an error: an image whose build broke does not boot on a
// bundle it can't name.
func TestLoadSpecSource_ASpecCommitThatNamesNoCommitIsAnError(t *testing.T) {
	dir := writeSpecSourceFiles(t, map[string]string{
		SpecCommitFile: "main\n",
		"solana.json":  `{"proposal": {"specs": [{"index": "SOLANA"}]}}`,
	})

	_, err := LoadSpecSource(dir)
	require.ErrorContains(t, err, "names no commit")
}

func TestLoadSpecSource_AMissingPathIsNotExist(t *testing.T) {
	_, err := LoadSpecSource(filepath.Join(t.TempDir(), "nowhere"))
	require.ErrorIs(t, err, fs.ErrNotExist)
}

func TestLoadSpecSource_ASourceInWhichNothingParses(t *testing.T) {
	dir := writeSpecSourceFiles(t, map[string]string{"solana.json": `{"proposal": `})
	_, err := LoadSpecSource(dir)
	require.ErrorIs(t, err, ErrNoSpecParsed)

	_, err = LoadSpecSource(t.TempDir())
	require.ErrorIs(t, err, ErrNoSpecParsed, "an empty folder")
}

func TestLoadSpecSource_OneFile(t *testing.T) {
	dir := writeSpecSourceFiles(t, map[string]string{"solana.json": `{"proposal": {"specs": [{"index": "SOLANA"}]}}`})

	source, err := LoadSpecSource(filepath.Join(dir, "solana.json"))
	require.NoError(t, err)
	require.Contains(t, source.Specs, "SOLANA")
	require.Empty(t, source.Commit, "one file names no commit")
}

func keysOf[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	return keys
}
