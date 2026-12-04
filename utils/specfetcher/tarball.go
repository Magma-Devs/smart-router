package specfetcher

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path"
	"sort"
	"strings"
	"syscall"

	types "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// MaxTarballDecompressedBytes caps how much decompressed tarball data is read
// (decompression-bomb guard for operator-supplied repository URLs).
const MaxTarballDecompressedBytes = 256 << 20 // 256 MiB

// fetchTarball downloads a repository archive (gzipped tarball) and parses
// every .json spec file directly under pathInRepo. Both GitHub (codeload) and
// GitLab (/-/archive/) serve archives outside their metered REST APIs, so a
// single unauthenticated request replaces the listing + per-file flow.
func (f *Fetcher) fetchTarball(ctx context.Context, tarballURL, pathInRepo string, setHeaders func(*http.Request)) (Result, error) {
	utils.FormatInfo("Fetching specs tarball",
		utils.LogAttr("tarball_url", tarballURL))

	fetchCtx, cancel := context.WithTimeout(ctx, f.config.FileFetchTimeout)
	defer cancel()

	resp, err := f.doRequest(fetchCtx, tarballURL, setHeaders)
	if err != nil {
		return Result{}, NewSourceError(ReasonHostUnreachable, fmt.Errorf("failed to fetch tarball: %w", err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return Result{}, NewSourceError(statusReason(resp.StatusCode), fmt.Errorf("tarball fetch error (status: %d)", resp.StatusCode))
	}

	result, err := extractSpecsFromTarGz(resp.Body, pathInRepo)
	if err != nil {
		if fetchCtx.Err() != nil && SourceFailureReason(err) == ReasonNotArchive {
			// The body stopped arriving: the fetch's deadline cut it off, whatever the reader made of
			// the bytes it had.
			return Result{}, NewSourceError(ReasonHostUnreachable, err)
		}
		return Result{}, err
	}

	logLoadedSpecs(result.Specs)
	return result, nil
}

// bodyReadReason is the reason a failure reading an archive's body counts under: a body the host
// stopped sending (a network error, a deadline, a connection cut short) is host_unreachable, and
// anything else is a body that is no gzipped tarball.
func bodyReadReason(err error) string {
	var netErr net.Error
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		errors.Is(err, syscall.ECONNRESET) || errors.As(err, &netErr) {
		return ReasonHostUnreachable
	}
	return ReasonNotArchive
}

// extractSpecsFromTarGz streams a gzipped tarball and parses every .json spec
// file directly under pathInRepo (matching the listing APIs' non-recursive
// directory semantics). The commit is the one the archive's pax global header
// names, when it names one (`git archive` writes it as the header's comment).
func extractSpecsFromTarGz(r io.Reader, pathInRepo string) (Result, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return Result{}, NewSourceError(bodyReadReason(err), fmt.Errorf("failed to decompress tarball: %w", err))
	}
	defer gz.Close()

	specs := make(map[string]types.Spec)
	var parseErrors, failed []string
	commit := ""

	tarReader := tar.NewReader(io.LimitReader(gz, MaxTarballDecompressedBytes))
	for {
		header, err := tarReader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return Result{}, NewSourceError(bodyReadReason(err), fmt.Errorf("failed to read tarball: %w", err))
		}
		if header.Typeflag == tar.TypeXGlobalHeader {
			if comment := header.PAXRecords["comment"]; isCommitID(comment) {
				commit = comment
			}
			continue
		}
		if header.Typeflag != tar.TypeReg {
			continue
		}

		// Every entry is prefixed with a "{repo}-{ref}/" top-level directory.
		relPath, ok := stripTarTopLevelDir(header.Name)
		if !ok || !isDirectJSONChild(relPath, pathInRepo) {
			continue
		}

		content, err := io.ReadAll(tarReader)
		if err != nil {
			return Result{}, NewSourceError(bodyReadReason(err), fmt.Errorf("failed to read %s from tarball: %w", header.Name, err))
		}

		fileSpecs, err := parseSpecProposal(content)
		if err != nil {
			parseErrors = append(parseErrors, fmt.Sprintf("%s: failed to parse JSON: %v", relPath, err))
			failed = append(failed, path.Base(relPath))
			continue
		}
		for k, v := range fileSpecs {
			specs[k] = v
		}
	}

	if len(specs) == 0 {
		if len(parseErrors) > 0 {
			return Result{}, NewSourceError(ReasonNoSpecParsed, fmt.Errorf("failed to parse specs from tarball: %s", strings.Join(parseErrors, "; ")))
		}
		return Result{}, NewSourceError(ReasonNoSpecParsed, fmt.Errorf("no .json spec files found in tarball path %q", pathInRepo))
	}

	if len(parseErrors) > 0 {
		utils.FormatWarning("Some spec files in the tarball failed to parse", nil,
			utils.LogAttr("error_count", len(parseErrors)),
			utils.LogAttr("errors", strings.Join(parseErrors, "; ")))
	}

	sort.Strings(failed)
	return Result{Specs: specs, Commit: commit, FailedFiles: failed}, nil
}

// isCommitID reports whether s is a full git commit id: 40 hex digits (SHA-1) or 64 (SHA-256).
func isCommitID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// stripTarTopLevelDir drops the top-level directory archives prefix on every
// entry ("{repo}-{ref}/..."). Returns false for the top-level dir entry itself.
func stripTarTopLevelDir(name string) (string, bool) {
	idx := strings.IndexByte(name, '/')
	if idx < 0 || idx+1 >= len(name) {
		return "", false
	}
	return name[idx+1:], true
}

// isDirectJSONChild reports whether relPath is a .json file directly inside
// dir — matching the listing APIs' behaviour of listing a single directory
// non-recursively (dir == "" means the repository root).
func isDirectJSONChild(relPath, dir string) bool {
	if !strings.HasSuffix(relPath, ".json") {
		return false
	}
	if dir == "" {
		return !strings.Contains(relPath, "/")
	}
	return path.Dir(relPath) == strings.TrimSuffix(dir, "/")
}
