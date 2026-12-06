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

// A SPEC_COMMIT that names no commit is reported beside the specs, which load: the caller decides
// whether it stops it (the bundle: an image whose build broke does not boot on specs it can't name)
// or only leaves the commit unknown (a --use-static-spec folder).
func TestLoadSpecSource_ASpecCommitThatNamesNoCommitIsReported(t *testing.T) {
	dir := writeSpecSourceFiles(t, map[string]string{
		SpecCommitFile: "5f5ed0b1\n",
		"solana.json":  `{"proposal": {"specs": [{"index": "SOLANA"}]}}`,
	})

	source, err := LoadSpecSource(dir)
	require.NoError(t, err)
	require.ErrorContains(t, source.CommitErr, "names no commit")
	require.Empty(t, source.Commit)
	require.Contains(t, source.Specs, "SOLANA")
}

// Files go by their path in the folder: a failed file in a subfolder is not the top-level file of the
// same name, and the chains of each are named apart.
func TestLoadSpecSource_FilesGoByTheirPathInTheFolder(t *testing.T) {
	dir := writeSpecSourceFiles(t, map[string]string{
		"ethereum.json": `{"proposal": {"specs": [{"index": "ETH1"}]}}`,
	})
	require.NoError(t, os.Mkdir(filepath.Join(dir, "testnet"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "testnet", "ethereum.json"), []byte(`{"proposal": `), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "testnet", "solana.json"), []byte(`{"proposal": {"specs": [{"index": "SOLANAT"}]}}`), 0o600))

	source, err := LoadSpecSource(dir)
	require.NoError(t, err)
	require.Equal(t, []string{"testnet/ethereum.json"}, source.FailedFiles)
	require.Equal(t, []string{"ETH1"}, source.FileChains["ethereum.json"])
	require.Equal(t, []string{"SOLANAT"}, source.FileChains["testnet/solana.json"])
}

// A subfolder that can't be read is a failure beside the rest, as GetAllSpecsFromLocalDir has it,
// not of the whole folder.
func TestLoadSpecSource_AnUnreadableSubfolderIsAFailureBesideTheRest(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a folder whatever its mode")
	}
	dir := writeSpecSourceFiles(t, map[string]string{
		"solana.json": `{"proposal": {"specs": [{"index": "SOLANA"}]}}`,
	})
	locked := filepath.Join(dir, "lost+found")
	require.NoError(t, os.Mkdir(locked, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(locked, "x.json"), []byte(`{}`), 0o600))
	require.NoError(t, os.Chmod(locked, 0))
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })

	source, err := LoadSpecSource(dir)
	require.NoError(t, err)
	require.Contains(t, source.Specs, "SOLANA")
	require.Equal(t, []string{"lost+found"}, source.FailedFiles)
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
