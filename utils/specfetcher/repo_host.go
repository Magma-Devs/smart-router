package specfetcher

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/magma-Devs/smart-router/utils"
)

// repoHost is what differs between the git hosts the fetcher reads: where the
// archive and the directory listing live, how a token is sent, which listing
// entries are files and where each one is downloaded from. The fetch itself —
// archive first, listing API as the fallback — is the same for every host.
type repoHost struct {
	name       string // "GitHub", "GitLab": names the host in log lines and errors
	archive    string // what the host calls its archive, in the fallback warning
	listingAPI string // the listing API's name, in the fallback warning
	anonymous  utils.Attribute
	fileType   string // the listing's type for a file entry
	tarballURL func(info *RepoInfo) string
	listingURL func(info *RepoInfo) string
	fileURL    func(info *RepoInfo, entry repoListingEntry) string
	setHeaders func(req *http.Request)
}

// repoListingEntry is one entry of a directory listing: GitHub's contents API
// and GitLab's tree API both name it, type it and (GitLab) give its full path.
type repoListingEntry struct {
	Name string `json:"name"`
	Type string `json:"type"` // GitHub: "file" or "dir"; GitLab: "blob" or "tree"
	Path string `json:"path"` // full path within the repository
}

// fetchFromRepo fetches all specs from one repository. It first downloads the
// repository archive — a single request outside the host's metered REST API —
// and falls back to the listing flow if the archive fetch fails.
//
// A tree URL does not say where its ref ends and its path starts, so each way to split it is asked
// for in turn, the shortest ref first, for as long as the host answers 404 (refSplits).
//
// When both fail, the source fails as a whole with the archive's reason: the archive is the source
// itself, the listing a way around a host that would not serve it.
func (f *Fetcher) fetchFromRepo(ctx context.Context, host repoHost, info *RepoInfo) (Result, error) {
	splits := refSplits(info)

	var tarballErr error
	var refsTried []string
	for i, split := range splits {
		result, err := f.fetchTarball(ctx, host.tarballURL(split), split.Path, host.setHeaders)
		if err == nil {
			logReadAs(info, split)
			return result, nil
		}
		refsTried = append(refsTried, refName(split))

		reason := SourceFailureReason(err)
		if reason == ReasonRefNotFound {
			if tarballErr == nil {
				tarballErr = err
			}
			continue
		}

		// The host did not say this ref is missing, so the listing starts at it. An archive that was
		// read proves the ref, and the listing then asks for no other.
		tarballErr = err
		splits = splits[i:]
		if reason == ReasonNoSpecParsed {
			splits = splits[:1]
		}
		break
	}

	utils.FormatWarning(host.name+" "+host.archive+" fetch failed, falling back to "+host.listingAPI, tarballErr,
		utils.LogAttr("repo", info.ProjectPath))

	var apiErr error
	for _, split := range splits {
		result, err := f.fetchFromRepoAPI(ctx, host, split)
		if err == nil {
			logReadAs(info, split)
			return result, nil
		}
		if !slices.Contains(refsTried, refName(split)) {
			refsTried = append(refsTried, refName(split))
		}
		if SourceFailureReason(err) != ReasonRefNotFound {
			apiErr = err
			break
		}
		if apiErr == nil {
			apiErr = err
		}
	}

	reason := SourceFailureReason(tarballErr)
	if reason == "" {
		reason = SourceFailureReason(apiErr)
	}
	if reason == "" {
		reason = ReasonHostUnreachable
	}
	return Result{}, NewSourceError(reason, fmt.Errorf("%s fetch failed (refs tried: %s; tarball: %v): %w",
		host.name, strings.Join(refsTried, ", "), tarballErr, apiErr))
}

// refSplits lists the ways to read info's ref and path, the shortest ref first. A branch or tag name
// may hold slashes, so tree/release/v1/specs is the ref "release", "release/v1" or
// "release/v1/specs", and only the host knows which one exists. An info with no path has one reading.
func refSplits(info *RepoInfo) []*RepoInfo {
	splits := []*RepoInfo{info}
	for last := info; last.Path != ""; {
		segment, rest, _ := strings.Cut(last.Path, "/")
		next := *last
		next.Branch, next.Path = last.Branch+"/"+segment, rest
		splits = append(splits, &next)
		last = &next
	}
	return splits
}

// logReadAs names the ref and path a tree URL was read as, when it could be read more than one way.
func logReadAs(info, split *RepoInfo) {
	if info.Path == "" {
		return
	}
	utils.FormatInfo("Read the tree url's specs at this ref and path",
		utils.LogAttr("repo", info.ProjectPath),
		utils.LogAttr("ref", refName(split)),
		utils.LogAttr("path", split.Path))
}

// refName is info's ref as an error names it; an empty one is the repository's default branch.
func refName(info *RepoInfo) string {
	if info.Branch == "" {
		return "HEAD"
	}
	return info.Branch
}

// fetchFromRepoAPI fetches all specs via the host's listing API — one
// rate-limited listing call plus one download per file.
func (f *Fetcher) fetchFromRepoAPI(ctx context.Context, host repoHost, info *RepoInfo) (Result, error) {
	apiURL := host.listingURL(info)

	utils.FormatInfo("Fetching spec file list from "+host.name,
		utils.LogAttr("api_url", apiURL))

	if f.config.Token != "" {
		utils.FormatInfo("Using "+host.name+" token authentication",
			utils.LogAttr("token_prefix", f.config.Token[:min(4, len(f.config.Token))]))
	} else {
		utils.FormatInfo("Using unauthenticated "+host.name+" access", host.anonymous)
	}

	// Fetch the directory listing
	apiCtx, cancel := context.WithTimeout(ctx, f.config.APITimeout)
	defer cancel()

	resp, err := f.doRequest(apiCtx, apiURL, host.setHeaders)
	if err != nil {
		return Result{}, NewSourceError(ReasonHostUnreachable, fmt.Errorf("failed to fetch from %s API: %w", host.name, err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return Result{}, NewSourceError(statusReason(resp.StatusCode), fmt.Errorf("%s API error (status: %d, body: %s)", host.name, resp.StatusCode, string(body)))
	}

	files, err := parseRepoListing(resp.Body, host, info)
	if err != nil {
		return Result{}, NewSourceError(ReasonNotArchive, err)
	}

	if len(files) == 0 {
		return Result{}, NewSourceError(ReasonNoSpecParsed, fmt.Errorf("no .json spec files found in repository"))
	}

	utils.FormatInfo("Found spec files to fetch",
		utils.LogAttr("file_count", len(files)))

	// Fetch all spec files in parallel
	return f.fetchFilesParallel(ctx, files, host.setHeaders)
}

// parseRepoListing parses a directory listing and returns its .json files with their download URLs.
func parseRepoListing(body io.Reader, host repoHost, info *RepoInfo) ([]listedFile, error) {
	var entries []repoListingEntry
	if err := json.NewDecoder(body).Decode(&entries); err != nil {
		return nil, fmt.Errorf("failed to parse %s API response: %w", host.name, err)
	}

	var files []listedFile
	for _, entry := range entries {
		if entry.Type == host.fileType && strings.HasSuffix(entry.Name, ".json") {
			files = append(files, listedFile{name: entry.Name, url: host.fileURL(info, entry)})
		}
	}
	return files, nil
}
