// Package specfetcher provides functionality to fetch chain specs from remote Git repositories.
// It supports both GitHub and GitLab (including self-hosted instances) with optional authentication.
package specfetcher

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	types "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// Default timeouts and concurrency settings
const (
	DefaultAPITimeout       = 5 * time.Second
	DefaultFileFetchTimeout = 45 * time.Second
	DefaultMaxConcurrency   = 10
)

// ProviderType identifies the Git hosting provider.
type ProviderType string

const (
	ProviderGitHub ProviderType = "github"
	ProviderGitLab ProviderType = "gitlab"
)

// RepoInfo contains parsed information about a Git repository URL.
type RepoInfo struct {
	Provider    ProviderType
	Host        string // e.g., "https://github.com" or "https://gitlab.example.com"
	ProjectPath string // e.g., "owner/repo" or "group/subgroup/repo"
	Branch      string // branch, tag, or commit; empty means the repository's default branch (HEAD)
	Path        string // path within the repository
}

// Config holds configuration for the spec fetcher.
type Config struct {
	// Token for authentication (GitHub PAT or GitLab PAT)
	Token string

	// Timeouts
	APITimeout       time.Duration
	FileFetchTimeout time.Duration

	// MaxConcurrency limits parallel file fetches
	MaxConcurrency int

	// HTTPClient allows custom HTTP client (useful for testing)
	HTTPClient *http.Client
}

// DefaultConfig returns a Config with sensible defaults.
func DefaultConfig() Config {
	return Config{
		APITimeout:       DefaultAPITimeout,
		FileFetchTimeout: DefaultFileFetchTimeout,
		MaxConcurrency:   DefaultMaxConcurrency,
		HTTPClient:       http.DefaultClient,
	}
}

// Fetcher handles fetching specs from remote Git repositories.
type Fetcher struct {
	config Config
}

// New creates a new Fetcher with the given configuration.
func New(config Config) *Fetcher {
	if config.APITimeout == 0 {
		config.APITimeout = DefaultAPITimeout
	}
	if config.FileFetchTimeout == 0 {
		config.FileFetchTimeout = DefaultFileFetchTimeout
	}
	if config.MaxConcurrency == 0 {
		config.MaxConcurrency = DefaultMaxConcurrency
	}
	if config.HTTPClient == nil {
		config.HTTPClient = http.DefaultClient
	}
	return &Fetcher{config: config}
}

// FetchAllSpecs fetches all specs from a remote repository.
func (f *Fetcher) FetchAllSpecs(ctx context.Context, repoURL string) (map[string]types.Spec, error) {
	result, err := f.FetchSource(ctx, repoURL)
	if err != nil {
		return nil, err
	}
	return result.Specs, nil
}

// FetchSource fetches all specs from a remote repository, with the commit its archive names and the
// files that failed beside them. A source that fails as a whole returns a SourceError naming why
// (PRD §5.6).
func (f *Fetcher) FetchSource(ctx context.Context, repoURL string) (Result, error) {
	info, err := ParseRepoURL(repoURL)
	if err != nil {
		return Result{}, fmt.Errorf("failed to parse repository URL: %w", err)
	}

	switch info.Provider {
	case ProviderGitHub:
		return f.fetchFromRepo(ctx, f.gitHub(), info)
	case ProviderGitLab:
		return f.fetchFromRepo(ctx, f.gitLab(), info)
	default:
		return Result{}, fmt.Errorf("unsupported provider: %s", info.Provider)
	}
}

// ParseRepoURL parses a GitHub or GitLab URL and extracts repository information.
//
// Supported URL formats:
//   - GitHub: https://github.com/{owner}/{repo}/tree/{branch}/{path}
//   - GitHub (default branch): https://github.com/{owner}/{repo}
//   - GitHub (tarball): https://codeload.github.com/{owner}/{repo}/tar.gz/{ref}
//     where {ref} is refs/heads/{branch}, refs/tags/{tag}, HEAD, or a bare ref
//   - GitLab: https://gitlab.com/{owner}/{repo}/-/tree/{branch}/{path}
//   - GitLab (self-hosted): https://gitlab.example.com/{group}/{repo}/-/tree/{branch}/{path}
//   - GitLab (default branch): https://gitlab.com/{owner}/{repo} — gitlab.com only,
//     bare self-hosted URLs carry no marker identifying them as GitLab
//   - GitLab (tarball): https://gitlab.com/{owner}/{repo}/-/archive/{ref}/{name}.tar.gz
//
// A tree URL's {branch} may hold slashes, and the URL does not say where it ends. Branch is then its
// first segment and Path the rest; the fetch asks the host for the longer refs (refSplits).
func ParseRepoURL(rawURL string) (*RepoInfo, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid URL: %w", err)
	}

	parts := splitPath(parsed.Path)
	host := parsed.Scheme + "://" + parsed.Host

	// Detect provider based on URL structure
	if parsed.Host == "github.com" {
		return parseGitHubURL(host, parts)
	}

	if parsed.Host == "codeload.github.com" {
		return parseCodeloadURL(parts)
	}

	// GitLab URLs contain "/-/" separator
	if containsGitLabSeparator(parts) {
		return parseGitLabURL(host, parts)
	}

	// Bare gitlab.com project URL (default branch, repository root). Self-hosted
	// hosts can't be auto-detected without the "/-/" separator.
	if parsed.Host == "gitlab.com" && len(parts) >= 2 && !containsReservedGitLabSegment(parts) {
		return &RepoInfo{
			Provider:    ProviderGitLab,
			Host:        host,
			ProjectPath: strings.Join(parts, "/"),
		}, nil
	}

	return nil, fmt.Errorf("unrecognized repository URL format: %s", rawURL)
}

// parseGitHubURL parses a GitHub repository URL.
// Accepted formats:
//   - owner/repo (default branch, repository root)
//   - owner/repo/tree/branch/path...
func parseGitHubURL(host string, parts []string) (*RepoInfo, error) {
	if len(parts) == 2 {
		return &RepoInfo{
			Provider:    ProviderGitHub,
			Host:        host,
			ProjectPath: parts[0] + "/" + parts[1],
		}, nil
	}

	if len(parts) < 4 || parts[2] != "tree" {
		return nil, fmt.Errorf("invalid GitHub URL: expected format https://github.com/owner/repo or https://github.com/owner/repo/tree/branch/path")
	}

	return &RepoInfo{
		Provider:    ProviderGitHub,
		Host:        host,
		ProjectPath: parts[0] + "/" + parts[1],
		Branch:      parts[3],
		Path:        strings.Join(parts[4:], "/"),
	}, nil
}

// parseCodeloadURL parses a codeload.github.com tarball URL.
// Expected format: owner/repo/tar.gz/{ref} where {ref} is refs/heads/{branch},
// refs/tags/{tag}, HEAD, or a bare branch/tag/commit.
func parseCodeloadURL(parts []string) (*RepoInfo, error) {
	if len(parts) < 4 || parts[2] != "tar.gz" {
		return nil, fmt.Errorf("invalid codeload URL: expected format https://codeload.github.com/owner/repo/tar.gz/{ref}")
	}

	ref := strings.Join(parts[3:], "/")
	ref = strings.TrimPrefix(ref, "refs/heads/")
	ref = strings.TrimPrefix(ref, "refs/tags/")
	if ref == "HEAD" {
		ref = ""
	}

	return &RepoInfo{
		Provider:    ProviderGitHub,
		Host:        "https://github.com",
		ProjectPath: parts[0] + "/" + parts[1],
		Branch:      ref,
	}, nil
}

// parseGitLabURL parses a GitLab repository URL.
// Expected formats:
//   - owner/repo/-/tree/branch/path... (or group/subgroup/repo/-/tree/branch/path...)
//   - owner/repo/-/archive/ref.../name.tar.gz
func parseGitLabURL(host string, parts []string) (*RepoInfo, error) {
	// Find the position of "-" which separates project path from tree/branch info
	dashIdx := -1
	for i, part := range parts {
		if part == "-" {
			dashIdx = i
			break
		}
	}

	if dashIdx >= 1 && dashIdx+2 < len(parts) && parts[dashIdx+1] == "archive" {
		return parseGitLabArchiveURL(host, parts, dashIdx)
	}

	if dashIdx < 1 || dashIdx+2 >= len(parts) || parts[dashIdx+1] != "tree" {
		return nil, fmt.Errorf("invalid GitLab URL: expected format https://gitlab.com/owner/repo/-/tree/branch/path")
	}

	var path string
	if len(parts) > dashIdx+3 {
		path = strings.Join(parts[dashIdx+3:], "/")
	}

	return &RepoInfo{
		Provider:    ProviderGitLab,
		Host:        host,
		ProjectPath: strings.Join(parts[:dashIdx], "/"),
		Branch:      parts[dashIdx+2],
		Path:        path,
	}, nil
}

// parseGitLabArchiveURL parses a GitLab /-/archive/ tarball URL.
// Expected format: owner/repo/-/archive/{ref...}/{name}.tar.gz — the ref may
// span multiple segments (slashed branch names); the final segment is the
// archive filename.
func parseGitLabArchiveURL(host string, parts []string, dashIdx int) (*RepoInfo, error) {
	last := parts[len(parts)-1]
	refParts := parts[dashIdx+2 : len(parts)-1]

	if !strings.HasSuffix(last, ".tar.gz") || len(refParts) == 0 {
		return nil, fmt.Errorf("invalid GitLab archive URL: expected format https://gitlab.com/owner/repo/-/archive/{ref}/{name}.tar.gz")
	}

	ref := strings.Join(refParts, "/")
	if ref == "HEAD" {
		ref = ""
	}

	return &RepoInfo{
		Provider:    ProviderGitLab,
		Host:        host,
		ProjectPath: strings.Join(parts[:dashIdx], "/"),
		Branch:      ref,
	}, nil
}

// containsReservedGitLabSegment guards the bare-URL form against web-UI paths
// (e.g. gitlab.com/owner/repo/tree/main without the "/-/" separator) being
// misread as a nested-group project path.
func containsReservedGitLabSegment(parts []string) bool {
	for _, part := range parts {
		switch part {
		case "tree", "blob", "archive", "raw", "tags", "commits":
			return true
		}
	}
	return false
}

// splitPath splits a URL path into non-empty components.
func splitPath(path string) []string {
	var parts []string
	for _, part := range strings.Split(path, "/") {
		if part != "" {
			parts = append(parts, part)
		}
	}
	return parts
}

// containsGitLabSeparator checks if the path contains the GitLab "/-/" separator.
func containsGitLabSeparator(parts []string) bool {
	for _, part := range parts {
		if part == "-" {
			return true
		}
	}
	return false
}

// fetchResult holds the result of fetching a single spec file.
type fetchResult struct {
	specs  map[string]types.Spec
	errors []string
	// failed is the file's name when it failed; parseFailed says whether the host served it and it
	// did not parse, as opposed to a file the host did not serve.
	failed      string
	parseFailed bool
}

// listedFile is one .json file a listing named: its name, and where it is downloaded from.
type listedFile struct {
	name string
	url  string
}

// doRequest performs an HTTP request with the configured client and timeout.
func (f *Fetcher) doRequest(ctx context.Context, url string, setHeaders func(*http.Request)) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	if setHeaders != nil {
		setHeaders(req)
	}

	return f.config.HTTPClient.Do(req)
}

// fetchFilesParallel fetches multiple files in parallel and parses them as specs. A file that fails
// beside good ones is named in the result's FailedFiles. When none loads, the source fails as a
// whole: host_unreachable when the host served none of them, no_spec_parsed otherwise.
func (f *Fetcher) fetchFilesParallel(ctx context.Context, files []listedFile, setHeaders func(*http.Request)) (Result, error) {
	resultChan := make(chan fetchResult, len(files))
	semaphore := make(chan struct{}, f.config.MaxConcurrency)

	for _, file := range files {
		go func(file listedFile) {
			semaphore <- struct{}{}        // acquire
			defer func() { <-semaphore }() // release

			url := file.url
			result := fetchResult{specs: make(map[string]types.Spec)}

			fetchCtx, cancel := context.WithTimeout(ctx, f.config.FileFetchTimeout)
			defer cancel()

			resp, err := f.doRequest(fetchCtx, url, setHeaders)
			if err != nil {
				result.errors = append(result.errors, fmt.Sprintf("%s: %v", url, err))
				result.failed = file.name
				resultChan <- result
				return
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				result.errors = append(result.errors, fmt.Sprintf("%s: HTTP %d", url, resp.StatusCode))
				result.failed = file.name
				resultChan <- result
				return
			}

			content, err := io.ReadAll(resp.Body)
			if err != nil {
				result.errors = append(result.errors, fmt.Sprintf("%s: failed to read body: %v", url, err))
				result.failed = file.name
				resultChan <- result
				return
			}

			fileSpecs, err := parseSpecProposal(content)
			if err != nil {
				result.errors = append(result.errors, fmt.Sprintf("%s: failed to parse JSON: %v", url, err))
				result.failed, result.parseFailed = file.name, true
				resultChan <- result
				return
			}

			result.specs = fileSpecs
			resultChan <- result
		}(file)
	}

	// Collect results
	specs := make(map[string]types.Spec)
	var fetchErrors, failed []string
	parseFailures := 0

	for i := 0; i < len(files); i++ {
		result := <-resultChan
		for k, v := range result.specs {
			specs[k] = v
		}
		fetchErrors = append(fetchErrors, result.errors...)
		if result.failed != "" {
			failed = append(failed, result.failed)
		}
		if result.parseFailed {
			parseFailures++
		}
	}

	if len(specs) == 0 {
		if len(fetchErrors) > 0 {
			reason := ReasonNoSpecParsed
			if parseFailures == 0 {
				reason = ReasonHostUnreachable
			}
			return Result{}, NewSourceError(reason, fmt.Errorf("failed to fetch specs: %s", strings.Join(fetchErrors, "; ")))
		}
		return Result{}, NewSourceError(ReasonNoSpecParsed, fmt.Errorf("no specs found"))
	}

	// Log any fetch errors
	if len(fetchErrors) > 0 {
		utils.FormatWarning("Some spec files failed to fetch", nil,
			utils.LogAttr("error_count", len(fetchErrors)),
			utils.LogAttr("errors", strings.Join(fetchErrors, "; ")))
	}

	logLoadedSpecs(specs)

	sort.Strings(failed)
	return Result{Specs: specs, FailedFiles: failed}, nil
}

// parseSpecProposal parses a spec-proposal JSON document into specs keyed by chain ID (Index).
func parseSpecProposal(content []byte) (map[string]types.Spec, error) {
	var proposal types.SpecAddProposalJSON
	if err := json.Unmarshal(content, &proposal); err != nil {
		return nil, err
	}

	specs := make(map[string]types.Spec, len(proposal.Proposal.Specs))
	for _, spec := range proposal.Proposal.Specs {
		specs[spec.Index] = spec
	}
	return specs, nil
}

// logLoadedSpecs logs the chain IDs loaded from a remote repository.
func logLoadedSpecs(specs map[string]types.Spec) {
	specIDs := make([]string, 0, len(specs))
	for id := range specs {
		specIDs = append(specIDs, id)
	}
	utils.FormatInfo("Loaded specs from remote repository",
		utils.LogAttr("spec_count", len(specs)),
		utils.LogAttr("spec_ids", strings.Join(specIDs, ", ")))
}
