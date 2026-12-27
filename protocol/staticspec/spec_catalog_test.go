package staticspec

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	speckeeper "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/specfetcher"
)

const (
	catalogTestCommit       = "5f5ed0b18c89ac5698847daa4e04e259920447fd"
	catalogTestSourceCommit = "1111111111111111111111111111111111111111"
)

// specFolder writes files into a new folder, with a SPEC_COMMIT when commit is set.
func specFolder(t *testing.T, commit string, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	if commit != "" {
		require.NoError(t, os.WriteFile(filepath.Join(dir, speckeeper.SpecCommitFile), []byte(commit+"\n"), 0o600))
	}
	for name, contents := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o600))
	}
	return dir
}

func fixture(t *testing.T, path string) string {
	t.Helper()
	contents, err := os.ReadFile(path)
	require.NoError(t, err)
	return string(contents)
}

// solanaBundle is a bundle holding the validator's SOLANA fixture: three error rows.
func solanaBundle(t *testing.T) string {
	return specFolder(t, catalogTestCommit, map[string]string{
		"solana.json":        fixture(t, "../specvalidate/testdata/specs/solana.json"),
		"compatibility.json": `{"schema_versions": {"1": {"min_router": "v1.8.0"}}}`,
	})
}

// replaceRemoteFetch has the catalog's repository sources answered by fetch until the test ends.
func replaceRemoteFetch(t *testing.T, fetch func(ctx context.Context, repoURL, token string) (specfetcher.Result, error)) {
	t.Helper()
	original := fetchRemoteSource
	fetchRemoteSource = fetch
	t.Cleanup(func() { fetchRemoteSource = original })
}

// No --use-static-spec: the router boots on its bundled specs, and names their commit (PRD §6).
func TestSpecCatalog_NoSourceIsTheBundle(t *testing.T) {
	bundle := solanaBundle(t)

	catalog, err := LoadSpecCatalog(context.Background(), bundle, nil, "", "")
	require.NoError(t, err)
	require.True(t, catalog.Bundled)
	require.Empty(t, catalog.SourceFallback)
	require.Equal(t, []SpecSourceInfo{{Kind: SourceKindBundled, Source: bundle, Commit: catalogTestCommit, Pinned: true}}, catalog.Sources)
	require.Len(t, catalog.Specs["SOLANA"].Errors.Rows, 3)
}

// Over a bundle, a loaded source supplies api definitions only: every chain runs on the bundled
// section, valid or not the source's (PRD §5.4). A chain the bundle lacks gets no section of its own.
// Whether the bundled section acts is RowsMayAct's: here the source is not pinned, so it doesn't.
func TestSpecCatalog_ASourceSuppliesApiDefinitionsAndTheBundledSectionIsTheChains(t *testing.T) {
	bundle := solanaBundle(t)
	source := specFolder(t, "", map[string]string{
		"solana.json": `{"proposal": {"specs": [{"index": "SOLANA", "name": "solana from the source", "errors": {"schema_version": 1, "rows": []}}]}}`,
		"newchain.json": `{"proposal": {"specs": [{"index": "NEWCHAIN", "name": "new", "errors": {"schema_version": 1, "rows": [` +
			`{"id": "new.a", "interface": "jsonrpc", "code": 1, "error": "NODE_INTERNAL_ERROR"}]}}]}}`,
	})

	catalog, err := LoadSpecCatalog(context.Background(), bundle, []string{source}, "", "")
	require.NoError(t, err)
	require.Empty(t, catalog.SourceFallback)
	require.Equal(t, "solana from the source", catalog.Specs["SOLANA"].Name, "the source's api definitions")
	require.Len(t, catalog.Specs["SOLANA"].Errors.Rows, 3, "the bundled section, not the source's empty one")
	require.Nil(t, catalog.Specs["NEWCHAIN"].Errors, "a chain the bundle lacks runs on no rows of its own")
	require.Equal(t, []SpecSourceInfo{
		{Kind: SourceKindBundled, Source: bundle, Commit: catalogTestCommit, Pinned: true},
		{Kind: SourceKindFolder, Source: source, Commit: UnknownCommit},
	}, catalog.Sources, "a folder without SPEC_COMMIT names the commit unknown")
	require.False(t, catalog.RowsMayAct, "the source is not pinned, so not even the bundled rows act")
}

// PRD §8.3's bad sources: each falls back to the bundle for every chain, with its reason.
func TestSpecCatalog_ASourceThatFailsAsAWholeFallsBackToTheBundle(t *testing.T) {
	const repo = "https://github.com/Magma-Devs/lava-specs/tree/main"
	cases := []struct {
		name   string
		source func(t *testing.T) string
		remote error
		want   string
	}{
		{name: "a folder that does not exist", source: func(t *testing.T) string { return filepath.Join(t.TempDir(), "nowhere") }, want: specfetcher.ReasonRefNotFound},
		{name: "an unparseable spec", source: func(t *testing.T) string {
			return specFolder(t, "", map[string]string{"solana.json": `{"proposal": `})
		}, want: specfetcher.ReasonNoSpecParsed},
		{name: "a missing ref", remote: specfetcher.NewSourceError(specfetcher.ReasonRefNotFound, errors.New("404")), want: specfetcher.ReasonRefNotFound},
		{name: "not an archive", remote: specfetcher.NewSourceError(specfetcher.ReasonNotArchive, errors.New("html")), want: specfetcher.ReasonNotArchive},
		{name: "a silent host", remote: specfetcher.NewSourceError(specfetcher.ReasonHostUnreachable, context.DeadlineExceeded), want: specfetcher.ReasonHostUnreachable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bundle := solanaBundle(t)
			source := repo
			if tc.source != nil {
				source = tc.source(t)
			} else {
				replaceRemoteFetch(t, func(context.Context, string, string) (specfetcher.Result, error) {
					return specfetcher.Result{}, tc.remote
				})
			}

			catalog, err := LoadSpecCatalog(context.Background(), bundle, []string{source}, "", "")
			require.NoError(t, err)
			require.Equal(t, tc.want, catalog.SourceFallback)
			require.Equal(t, []SpecSourceInfo{{Kind: SourceKindBundled, Source: bundle, Commit: catalogTestCommit, Pinned: true}}, catalog.Sources)
			require.Len(t, catalog.Specs["SOLANA"].Errors.Rows, 3)
		})
	}
}

// A repository source names the commit its archive names (PRD §6).
func TestSpecCatalog_ARepositoryNamesItsArchivesCommit(t *testing.T) {
	bundle := solanaBundle(t)
	const repo = "https://github.com/Magma-Devs/lava-specs/tree/main"
	replaceRemoteFetch(t, func(context.Context, string, string) (specfetcher.Result, error) {
		return specfetcher.Result{Specs: map[string]spectypes.Spec{"SOLANA": {Index: "SOLANA"}}, Commit: catalogTestSourceCommit}, nil
	})

	catalog, err := LoadSpecCatalog(context.Background(), bundle, []string{repo}, "", "")
	require.NoError(t, err)
	require.Equal(t, SpecSourceInfo{Kind: SourceKindURL, Source: repo, Commit: catalogTestSourceCommit}, catalog.Sources[1])
}

// A file that fails beside good ones leaves the chains the bundle's file of the same name defines on
// the spec they had, here their bundled one, and they carry source_file_failed (PRD §5.6).
func TestSpecCatalog_AFailedFileLeavesItsChainsOnTheirBundledSpec(t *testing.T) {
	bundle := solanaBundle(t)
	source := specFolder(t, "", map[string]string{
		"solana.json": `{"proposal": `,
		"other.json":  `{"proposal": {"specs": [{"index": "OTHER", "name": "other"}]}}`,
	})

	catalog, err := LoadSpecCatalog(context.Background(), bundle, []string{source}, "", "")
	require.NoError(t, err)
	require.Empty(t, catalog.SourceFallback, "a failed file is no failed source")
	require.Equal(t, map[string]bool{"SOLANA": true}, catalog.FailedFileChains)
	require.Contains(t, catalog.Specs, "OTHER")

	chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	report, err := LoadSpecFromCatalog(chainParser, catalog, routersession.RPCEndpoint{ChainID: "SOLANA", ApiInterface: spectypes.APIInterfaceJsonRPC})
	require.NoError(t, err)
	require.True(t, report.SourceFileFailed)
	require.Equal(t, ReasonSourceFileFailed, report.PolicyFallbackReason())
	require.Contains(t, PolicyFallbackReasons, ReasonSourceFileFailed)
}

// A failed file's chains keep the spec they had before the source: an earlier source's, not the
// bundled one, so a good override from that source is not lost.
func TestSpecCatalog_AFailedFileKeepsAnEarlierSourcesSpec(t *testing.T) {
	bundle := solanaBundle(t)
	earlier := specFolder(t, "", map[string]string{
		"solana.json": `{"proposal": {"specs": [{"index": "SOLANA", "name": "solana from the earlier source"}]}}`,
	})
	later := specFolder(t, "", map[string]string{
		"solana.json": `{"proposal": `,
		"other.json":  `{"proposal": {"specs": [{"index": "OTHER", "name": "other"}]}}`,
	})

	catalog, err := LoadSpecCatalog(context.Background(), bundle, []string{earlier, later}, "", "")
	require.NoError(t, err)
	require.Equal(t, "solana from the earlier source", catalog.Specs["SOLANA"].Name)
	require.Len(t, catalog.Specs["SOLANA"].Errors.Rows, 3, "with the bundled section, as every source's chain")
	require.Equal(t, map[string]bool{"SOLANA": true}, catalog.FailedFileChains, "the later source meant to change it")
}

// A chain another file of the same source loaded runs on that file's spec, and is not flagged; a
// failed file in a subfolder is not the bundle's top-level file of the same name.
func TestSpecCatalog_AFailedFileNamesOnlyTheChainsNoOtherFileLoaded(t *testing.T) {
	bundle := specFolder(t, catalogTestCommit, map[string]string{
		"solana.json":   `{"proposal": {"specs": [{"index": "SOLANA"}, {"index": "SOLANAT", "imports": ["SOLANA"]}]}}`,
		"ethereum.json": `{"proposal": {"specs": [{"index": "ETH1"}]}}`,
	})
	source := specFolder(t, "", map[string]string{
		"solana.json":   `{"proposal": `,
		"solanat.json":  `{"proposal": {"specs": [{"index": "SOLANAT", "name": "solanat from another file", "imports": ["SOLANA"]}]}}`,
		"ethereum.json": `{"proposal": {"specs": [{"index": "ETH1", "name": "eth from the source"}]}}`,
	})
	require.NoError(t, os.Mkdir(filepath.Join(source, "testnet"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(source, "testnet", "ethereum.json"), []byte(`{"proposal": `), 0o600))

	catalog, err := LoadSpecCatalog(context.Background(), bundle, []string{source}, "", "")
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"SOLANA": true}, catalog.FailedFileChains)
	require.Equal(t, "solanat from another file", catalog.Specs["SOLANAT"].Name)
	require.Equal(t, "eth from the source", catalog.Specs["ETH1"].Name, "testnet/ethereum.json is not ethereum.json")
}

// A later source that loads a chain an earlier source's failed file flagged clears the flag: the
// chain runs on that source's spec.
func TestSpecCatalog_ALaterSourceThatLoadsTheChainClearsTheFlag(t *testing.T) {
	bundle := solanaBundle(t)
	earlier := specFolder(t, "", map[string]string{
		"solana.json": `{"proposal": `,
		"other.json":  `{"proposal": {"specs": [{"index": "OTHER"}]}}`,
	})
	later := specFolder(t, "", map[string]string{
		"solana.json": `{"proposal": {"specs": [{"index": "SOLANA", "name": "solana from the later source"}]}}`,
	})

	catalog, err := LoadSpecCatalog(context.Background(), bundle, []string{earlier, later}, "", "")
	require.NoError(t, err)
	require.Empty(t, catalog.FailedFileChains)
	require.Equal(t, "solana from the later source", catalog.Specs["SOLANA"].Name)
}

// A --use-static-spec folder whose SPEC_COMMIT names no commit still loads; its commit reads unknown.
func TestSpecCatalog_AFolderWhoseSpecCommitNamesNoCommitLoads(t *testing.T) {
	bundle := solanaBundle(t)
	source := specFolder(t, "5f5ed0b1", map[string]string{
		"solana.json": `{"proposal": {"specs": [{"index": "SOLANA", "name": "solana from the source"}]}}`,
	})

	catalog, err := LoadSpecCatalog(context.Background(), bundle, []string{source}, "", "")
	require.NoError(t, err)
	require.Empty(t, catalog.SourceFallback)
	require.Equal(t, "solana from the source", catalog.Specs["SOLANA"].Name)
	require.Equal(t, SpecSourceInfo{Kind: SourceKindFolder, Source: source, Commit: UnknownCommit}, catalog.Sources[1])
}

// The reason a source that failed as a whole counts under, for the errors no SourceError names.
func TestSourceFailureReason(t *testing.T) {
	require.Equal(t, specfetcher.ReasonRefNotFound, sourceFailureReason(fs.ErrNotExist))
	require.Equal(t, specfetcher.ReasonHostUnreachable, sourceFailureReason(fmt.Errorf("stat: %w", fs.ErrPermission)), "a path the router may not read")
	require.Equal(t, specfetcher.ReasonHostUnreachable, sourceFailureReason(fmt.Errorf("fetch: %w", context.Canceled)))
	require.Equal(t, specfetcher.ReasonHostUnreachable, sourceFailureReason(&net.OpError{Op: "dial", Err: errors.New("refused")}))
	require.Equal(t, specfetcher.ReasonNotArchive, sourceFailureReason(specfetcher.NewSourceError(specfetcher.ReasonNotArchive, errors.New("html"))))
	require.Equal(t, specfetcher.ReasonNoSpecParsed, sourceFailureReason(speckeeper.ErrNoSpecParsed))
}

// Without a bundle, a binary run outside its image, the sources load as they always have: a failed
// one stops the boot, and no source at all can't start.
func TestSpecCatalog_WithoutABundle(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "no-bundle")

	_, err := LoadSpecCatalog(context.Background(), missing, nil, "", "")
	require.ErrorContains(t, err, "no spec source")

	_, err = LoadSpecCatalog(context.Background(), missing, []string{filepath.Join(t.TempDir(), "nowhere")}, "", "")
	require.ErrorContains(t, err, "failed loading specs from source")

	source := specFolder(t, "", map[string]string{"solana.json": fixture(t, "../specvalidate/testdata/specs/solana.json")})
	catalog, err := LoadSpecCatalog(context.Background(), missing, []string{source}, "", "")
	require.NoError(t, err)
	require.False(t, catalog.Bundled)
	require.Len(t, catalog.Specs["SOLANA"].Errors.Rows, 3, "with no bundle, the source's section is the only one")
}

// A bundle with a file that doesn't load is a broken image: the router does not boot on part of it.
func TestSpecCatalog_ABrokenBundleIsAnError(t *testing.T) {
	bundle := specFolder(t, catalogTestCommit, map[string]string{"solana.json": `{"proposal": `, "other.json": `{"proposal": {"specs": [{"index": "OTHER"}]}}`})

	_, err := LoadSpecCatalog(context.Background(), bundle, nil, "", "")
	require.ErrorContains(t, err, "bundled spec files failed to load")

	unnamed := specFolder(t, "main", map[string]string{"solana.json": `{"proposal": {"specs": [{"index": "SOLANA"}]}}`})
	_, err = LoadSpecCatalog(context.Background(), unnamed, nil, "", "")
	require.ErrorContains(t, err, "names no commit", "a bundle the router can't name")
}

// PRD §5.4 (MAG-5609): a source is pinned when it is a lava-specs URL at a full commit or a folder
// whose SPEC_COMMIT names one, a bundle included, and the chains' rows may act only when every source
// the router loaded is pinned.
func TestSpecCatalog_RowsMayActOnlyWhenEverySourceIsPinned(t *testing.T) {
	const (
		pinnedURL = "https://github.com/magma-devs/lava-specs/tree/" + catalogTestSourceCommit + "/"
		branchURL = "https://github.com/magma-devs/lava-specs/tree/main/"
		forkURL   = "https://github.com/someone/lava-specs/tree/" + catalogTestSourceCommit + "/"
	)
	replaceRemoteFetch(t, func(context.Context, string, string) (specfetcher.Result, error) {
		return specfetcher.Result{Specs: map[string]spectypes.Spec{"SOLANA": {Index: "SOLANA"}}, Commit: catalogTestSourceCommit}, nil
	})
	spec := map[string]string{"solana.json": `{"proposal": {"specs": [{"index": "SOLANA", "name": "solana"}]}}`}
	noBundle := filepath.Join(t.TempDir(), "no-bundle")
	pinnedFolder := specFolder(t, catalogTestSourceCommit, spec)
	unpinnedFolder := specFolder(t, "", spec)

	cases := []struct {
		name       string
		bundle     string
		sources    []string
		pinned     []bool // per source, the bundle first where there is one
		rowsMayAct bool
	}{
		{"a bundle whose SPEC_COMMIT names a commit", solanaBundle(t), nil, []bool{true}, true},
		{"a bundle without one", specFolder(t, "", spec), nil, []bool{false}, false},
		{"a bundle with an unpinned source over it", solanaBundle(t), []string{branchURL}, []bool{true, false}, false},
		{"a bundle with a pinned source over it", solanaBundle(t), []string{pinnedURL}, []bool{true, true}, true},
		{"a lava-specs URL at a full commit", noBundle, []string{pinnedURL}, []bool{true}, true},
		{"a lava-specs URL at a branch", noBundle, []string{branchURL}, []bool{false}, false},
		{"a fork's URL at the same commit", noBundle, []string{forkURL}, []bool{false}, false},
		{"a folder with a SPEC_COMMIT", noBundle, []string{pinnedFolder}, []bool{true}, true},
		{"a folder without one", noBundle, []string{unpinnedFolder}, []bool{false}, false},
		{"every source pinned", noBundle, []string{pinnedURL, pinnedFolder}, []bool{true, true}, true},
		{"one source unpinned", noBundle, []string{pinnedURL, unpinnedFolder}, []bool{true, false}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			catalog, err := LoadSpecCatalog(context.Background(), tc.bundle, tc.sources, "", "")
			require.NoError(t, err)
			require.Equal(t, tc.rowsMayAct, catalog.RowsMayAct)
			var pinned []bool
			for _, info := range catalog.Sources {
				pinned = append(pinned, info.Pinned)
			}
			require.Equal(t, tc.pinned, pinned)
		})
	}

	// Sources that fail as a whole leave the bundle, whose rows act when it names its commit.
	fellBack, err := LoadSpecCatalog(context.Background(), solanaBundle(t), []string{filepath.Join(t.TempDir(), "nowhere")}, "", "")
	require.NoError(t, err)
	require.NotEmpty(t, fellBack.SourceFallback)
	require.True(t, fellBack.RowsMayAct)
}
