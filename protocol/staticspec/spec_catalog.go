package staticspec

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net"
	"sort"
	"strings"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	speckeeper "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/specfetcher"
)

// The kinds of spec source smartrouter_spec_source_info names (PRD §6).
const (
	SourceKindBundled = "bundled"
	SourceKindURL     = "url"
	SourceKindFolder  = "folder"
	// UnknownCommit is the commit of a source that names none: a folder without SPEC_COMMIT, or a
	// repository the listing API served.
	UnknownCommit = "unknown"
)

// ReasonSourceFileFailed is the policy-fallback reason of a chain whose file failed in a loaded source
// (PRD §5.6): the chain kept the spec it had before that source, its bundled one or an earlier
// source's, and with it the bundled errors section. smartrouter_spec_policy_fallback and
// smartrouter_spec_errors_section_dropped_total carry it beside the validator's reasons.
const ReasonSourceFileFailed = "source_file_failed"

// SpecSourceInfo is one spec source the router loaded: smartrouter_spec_source_info{kind, source,
// commit} = 1.
type SpecSourceInfo struct {
	Kind   string
	Source string
	Commit string
}

// SpecCatalog is the specs the router serves, loaded once per process (MAG-5601): the specs its image
// bundles, with the api definitions of the --use-static-spec sources over them.
type SpecCatalog struct {
	Specs map[string]spectypes.Spec
	// Bundled says whether the router has a bundle: a router run outside its image has none.
	Bundled bool
	// Sources are the sources the specs came from: the bundle, then each loaded source over it.
	Sources []SpecSourceInfo
	// SourceFallback is why the sources were replaced by the bundle as a whole (a
	// specfetcher.Reason*), "" when they loaded or there were none.
	SourceFallback string
	// FailedFileChains are the chains whose file failed in a loaded source and that no later source
	// loaded: each kept the spec it had before that source, its bundled one or an earlier source's.
	FailedFileChains map[string]bool
}

// LoadSpecCatalog loads the router's specs, once per process:
//
//   - No source: the bundle (PRD §6).
//   - Sources: the bundle, with each source's specs over it, in order. A source's `errors` sections
//     never act (PRD §5.4): every chain keeps the bundled section, none for a chain the bundle
//     lacks, and a chain whose loaded section differs from the bundled one is logged.
//   - A source that fails as a whole: the bundle for every chain, with the reason (PRD §5.6).
//   - A file that fails beside good ones: the chains the bundle's file of the same path defines keep
//     the spec they had before that source, the bundled one or an earlier source's, unless another
//     file of the source loaded them, and carry source_file_failed until a later source loads them.
//
// Without a bundle, a router run outside its image, the sources load as they always have and a
// failed source stops the boot: there is nothing to fall back to. With neither, the router can't
// start.
func LoadSpecCatalog(ctx context.Context, bundledDir string, sources []string, githubToken, gitlabToken string) (*SpecCatalog, error) {
	sources = expandCommaSeparatedPaths(sources)
	bundle, err := loadBundle(bundledDir)
	if err != nil {
		return nil, err
	}
	if bundle == nil && len(sources) == 0 {
		return nil, utils.FormatError("no spec source: this router has no bundled specs, so it needs --use-static-spec", nil,
			utils.LogAttr("bundled_spec_dir", bundledDir))
	}

	catalog := &SpecCatalog{Specs: map[string]spectypes.Spec{}, FailedFileChains: map[string]bool{}}
	if bundle != nil {
		catalog.Bundled = true
		for chainID, spec := range bundle.Specs {
			catalog.Specs[chainID] = spec
		}
		catalog.Sources = append(catalog.Sources, SpecSourceInfo{Kind: SourceKindBundled, Source: bundledDir, Commit: commitOrUnknown(bundle.Commit)})
	}

	fromSource := map[string]bool{}
	for i, source := range sources {
		utils.FormatInfo("Loading specs from source",
			utils.LogAttr("source_index", i+1),
			utils.LogAttr("total_sources", len(sources)),
			utils.LogAttr("source", source))
		loaded, err := loadSource(ctx, source, githubToken, gitlabToken)
		if err != nil {
			if bundle == nil {
				return nil, utils.FormatError("failed loading specs from source", err,
					utils.LogAttr("source_index", i+1),
					utils.LogAttr("source", source))
			}
			reason := sourceFailureReason(err)
			utils.FormatWarning("Spec source failed: the router runs on its bundled specs for every chain", err,
				utils.LogAttr("source", source),
				utils.LogAttr("reason", reason),
				utils.LogAttr("bundled_commit", commitOrUnknown(bundle.Commit)))
			return bundledOnly(bundle, bundledDir, reason), nil
		}
		catalog.Sources = append(catalog.Sources, loaded.info)
		for chainID, spec := range loaded.specs {
			if bundle != nil {
				spec.Errors = bundledSection(bundle, chainID, spec.Errors, source)
			}
			if fromSource[chainID] {
				utils.FormatInfo("Overriding spec from later source",
					utils.LogAttr("chain_id", chainID),
					utils.LogAttr("source", source))
			}
			fromSource[chainID] = true
			catalog.Specs[chainID] = spec
			// The chain runs on this source's spec: an earlier source's failed file no longer holds it.
			delete(catalog.FailedFileChains, chainID)
		}
		if len(loaded.failedFiles) == 0 {
			continue
		}
		if bundle == nil {
			utils.FormatWarning("Spec files failed beside good ones: their chains are not loaded from this source", nil,
				utils.LogAttr("source", source),
				utils.LogAttr("files", strings.Join(loaded.failedFiles, ", ")))
			continue
		}
		// A file that doesn't parse can't name its chains, so the bundle's file of the same path, relative
		// to its folder, names them. Nothing of the failed file loaded, so each keeps the spec it had: the
		// bundled one, or an earlier source's. A chain another file of this source loaded runs on that.
		kept := map[string]bool{}
		for _, file := range loaded.failedFiles {
			for _, chainID := range bundle.FileChains[file] {
				if _, loadedHere := loaded.specs[chainID]; loadedHere {
					continue
				}
				catalog.FailedFileChains[chainID] = true
				kept[chainID] = true
			}
		}
		utils.FormatWarning("Spec files failed beside good ones: their chains keep the spec they had before this source", nil,
			utils.LogAttr("source", source),
			utils.LogAttr("files", strings.Join(loaded.failedFiles, ", ")),
			utils.LogAttr("chains", strings.Join(sortedKeys(kept), ", ")))
	}

	if len(catalog.Specs) == 0 {
		return nil, utils.FormatError("no specs loaded from any source", nil,
			utils.LogAttr("sources", sources))
	}
	for _, info := range catalog.Sources {
		utils.FormatInfo("Spec source loaded",
			utils.LogAttr("kind", info.Kind),
			utils.LogAttr("source", info.Source),
			utils.LogAttr("commit", info.Commit),
			utils.LogAttr("specs", len(catalog.Specs)))
	}
	return catalog, nil
}

// loadBundle loads the bundled specs, nil when the router has none: no directory configured, or none
// at the path (a binary run outside its image). A bundle that is there and doesn't load is an
// error: the image is broken.
func loadBundle(bundledDir string) (*speckeeper.SpecSource, error) {
	if bundledDir == "" {
		return nil, nil
	}
	bundle, err := speckeeper.LoadSpecSource(bundledDir)
	if errors.Is(err, fs.ErrNotExist) {
		utils.FormatInfo("No bundled specs at the bundled spec dir: the router loads only --use-static-spec",
			utils.LogAttr("bundled_spec_dir", bundledDir))
		return nil, nil
	}
	if err != nil {
		return nil, utils.FormatError("failed loading the bundled specs", err,
			utils.LogAttr("bundled_spec_dir", bundledDir))
	}
	if bundle.CommitErr != nil {
		return nil, utils.FormatError("the bundled specs' SPEC_COMMIT names no commit", bundle.CommitErr,
			utils.LogAttr("bundled_spec_dir", bundledDir))
	}
	if len(bundle.FailedFiles) > 0 {
		return nil, utils.FormatError("bundled spec files failed to load", nil,
			utils.LogAttr("bundled_spec_dir", bundledDir),
			utils.LogAttr("files", strings.Join(bundle.FailedFiles, ", ")))
	}
	return &bundle, nil
}

// bundledOnly is the catalog of a router whose sources failed as a whole: its bundle, for every
// chain.
func bundledOnly(bundle *speckeeper.SpecSource, bundledDir, reason string) *SpecCatalog {
	catalog := &SpecCatalog{
		Specs:            make(map[string]spectypes.Spec, len(bundle.Specs)),
		Bundled:          true,
		Sources:          []SpecSourceInfo{{Kind: SourceKindBundled, Source: bundledDir, Commit: commitOrUnknown(bundle.Commit)}},
		SourceFallback:   reason,
		FailedFileChains: map[string]bool{},
	}
	for chainID, spec := range bundle.Specs {
		catalog.Specs[chainID] = spec
	}
	return catalog
}

// bundledSection is the section a chain loaded from a source runs on: the bundled one (PRD §5.4).
// A loaded section that differs from it is logged.
func bundledSection(bundle *speckeeper.SpecSource, chainID string, loaded *spectypes.ErrorsSection, source string) *spectypes.ErrorsSection {
	var bundled *spectypes.ErrorsSection
	if spec, ok := bundle.Specs[chainID]; ok {
		bundled = spec.Errors
	}
	if !sameSection(loaded, bundled) {
		utils.FormatWarning("A loaded source's errors section differs from the bundled one: the bundled section acts (PRD §5.4)", nil,
			utils.LogAttr("chain_id", chainID),
			utils.LogAttr("source", source),
			utils.LogAttr("bundled_has_section", bundled != nil),
			utils.LogAttr("loaded_has_section", loaded != nil))
	}
	return bundled
}

// sameSection compares two sections as their spec files wrote them, whitespace aside.
func sameSection(a, b *spectypes.ErrorsSection) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return bytes.Equal(compactJSON(a.Raw()), compactJSON(b.Raw()))
}

func compactJSON(raw json.RawMessage) []byte {
	var buf bytes.Buffer
	if err := json.Compact(&buf, raw); err != nil {
		return raw
	}
	return buf.Bytes()
}

// fetchRemoteSource fetches a repository source; tests replace it.
var fetchRemoteSource = specfetcher.FetchSourceFromRemote

// loadedSource is one --use-static-spec source as it loaded.
type loadedSource struct {
	specs       map[string]spectypes.Spec
	info        SpecSourceInfo
	failedFiles []string
}

// loadSource loads one source: a GitHub or GitLab repository, or a local folder or file.
func loadSource(ctx context.Context, source, githubToken, gitlabToken string) (loadedSource, error) {
	if specfetcher.IsRemoteRepoURL(source) {
		token := ""
		if specfetcher.IsGitHubURL(source) {
			token = githubToken
		} else if specfetcher.IsGitLabURL(source) {
			token = gitlabToken
		}
		result, err := fetchRemoteSource(ctx, source, token)
		if err != nil {
			return loadedSource{}, utils.FormatError("failed fetching specs from remote repository", err,
				utils.LogAttr("repo_url", source))
		}
		return loadedSource{specs: result.Specs, failedFiles: result.FailedFiles, info: SpecSourceInfo{Kind: SourceKindURL, Source: source, Commit: commitOrUnknown(result.Commit)}}, nil
	}
	loaded, err := speckeeper.LoadSpecSource(source)
	if err != nil {
		return loadedSource{}, err
	}
	if loaded.CommitErr != nil {
		// The folder's specs loaded; only the name of their commit is wrong.
		utils.FormatWarning("Spec folder's SPEC_COMMIT names no commit: its commit reads unknown", loaded.CommitErr,
			utils.LogAttr("source", source))
	}
	return loadedSource{specs: loaded.Specs, failedFiles: loaded.FailedFiles, info: SpecSourceInfo{Kind: SourceKindFolder, Source: source, Commit: commitOrUnknown(loaded.Commit)}}, nil
}

// sourceFailureReason is the PRD §5.6 reason a source that failed as a whole counts under: the one a
// specfetcher.SourceError names; ref_not_found for a local path that does not exist; host_unreachable
// for one the router may not read, a network error or a cancelled load; no_spec_parsed otherwise (a
// source that was read and in which nothing parsed).
func sourceFailureReason(err error) string {
	if reason := specfetcher.SourceFailureReason(err); reason != "" {
		return reason
	}
	var netErr net.Error
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return specfetcher.ReasonRefNotFound
	case errors.Is(err, fs.ErrPermission), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr):
		return specfetcher.ReasonHostUnreachable
	}
	return specfetcher.ReasonNoSpecParsed
}

func commitOrUnknown(commit string) string {
	if commit == "" {
		return UnknownCommit
	}
	return commit
}

func sortedKeys(set map[string]bool) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
