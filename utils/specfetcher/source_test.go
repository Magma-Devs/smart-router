package specfetcher

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"net/http"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const testCommit = "5f5ed0b18c89ac5698847daa4e04e259920447fd"

// buildTarballWithCommit is buildTarball with the pax global header `git archive` writes: GitHub's
// and GitLab's archives name their commit in its comment.
func buildTarballWithCommit(t *testing.T, topDir, commit string, files map[string][]byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	require.NoError(t, tw.WriteHeader(&tar.Header{Typeflag: tar.TypeXGlobalHeader, Name: "pax_global_header", PAXRecords: map[string]string{"comment": commit}}))
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: topDir + "/", Typeflag: tar.TypeDir, Mode: 0o755}))
	for name, content := range files {
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: topDir + "/" + name, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(content))}))
		_, err := tw.Write(content)
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	require.NoError(t, gz.Close())
	return buf.Bytes()
}

// The commit a source reports is the one its archive names (PRD §6: smartrouter_spec_source_info),
// and a file that fails beside good ones is named, not dropped silently (PRD §5.6).
func TestFetchSource_TheArchiveNamesItsCommitAndAFailedFile(t *testing.T) {
	tarball := buildTarballWithCommit(t, "lava-specs-main", testCommit, map[string][]byte{
		"ethereum.json":      specProposalJSON("ETH1"),
		"solana.json":        []byte(`{"proposal": {"specs": [`),
		"compatibility.json": []byte(`{"schema_versions": {"1": {"min_router": "v1.8.0"}}}`),
	})
	fetcher := newTestFetcher(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/magma-devs/lava-specs/tar.gz/main" {
			_, _ = w.Write(tarball)
			return
		}
		http.NotFound(w, r)
	}))

	result, err := fetcher.FetchSource(context.Background(), "https://github.com/magma-devs/lava-specs/tree/main/")
	require.NoError(t, err)
	require.Equal(t, testCommit, result.Commit)
	require.Equal(t, []string{"solana.json"}, result.FailedFiles, "compatibility.json holds no spec and is no failure")
	require.Contains(t, result.Specs, "ETH1")
	require.Len(t, result.Specs, 1)
}

// An archive with no pax global header names no commit; the router reports "unknown" then.
func TestFetchSource_AnArchiveWithoutTheHeaderNamesNoCommit(t *testing.T) {
	tarball := buildTarball(t, "repo-main", map[string][]byte{"ethereum.json": specProposalJSON("ETH1")})
	fetcher := newTestFetcher(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/user/repo/tar.gz/main" {
			_, _ = w.Write(tarball)
			return
		}
		http.NotFound(w, r)
	}))

	result, err := fetcher.FetchSource(context.Background(), "https://github.com/user/repo/tree/main/")
	require.NoError(t, err)
	require.Empty(t, result.Commit)
}

// A file the listing names and the host does not serve is named too.
func TestFetchSource_TheListingNamesAFileThatFailed(t *testing.T) {
	fetcher := newTestFetcher(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/user/repo/contents/":
			_, _ = w.Write([]byte(`[{"name": "ethereum.json", "type": "file"}, {"name": "solana.json", "type": "file"}]`))
		case "/user/repo/main/ethereum.json":
			_, _ = w.Write(specProposalJSON("ETH1"))
		case "/user/repo/main/solana.json":
			_, _ = w.Write([]byte(`not json`))
		default:
			http.NotFound(w, r)
		}
	}))

	result, err := fetcher.FetchSource(context.Background(), "https://github.com/user/repo/tree/main/")
	require.NoError(t, err)
	require.Equal(t, []string{"solana.json"}, result.FailedFiles)
	require.Empty(t, result.Commit, "the listing names no commit")
}

// PRD §8.3's bad sources, each with the reason smartrouter_spec_source_fallback_total counts.
func TestFetchSource_ASourceThatFailsAsAWholeNamesItsReason(t *testing.T) {
	cases := []struct {
		name    string
		handler http.HandlerFunc
		want    string
	}{
		{
			name:    "missing ref",
			handler: func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) },
			want:    ReasonRefNotFound,
		},
		{
			name: "not an archive",
			handler: func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/user/repo/tar.gz/main" {
					_, _ = w.Write([]byte("<html>a sign-in page</html>"))
					return
				}
				http.NotFound(w, r)
			},
			want: ReasonNotArchive,
		},
		{
			name: "unparseable specs",
			handler: func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/user/repo/tar.gz/main" {
					_, _ = w.Write(buildTarball(t, "repo-main", map[string][]byte{"ethereum.json": []byte(`{"proposal": `)}))
					return
				}
				if r.URL.Path == "/repos/user/repo/contents/" {
					_, _ = w.Write([]byte(`[{"name": "ethereum.json", "type": "file"}]`))
					return
				}
				_, _ = w.Write([]byte(`{"proposal": `))
			},
			want: ReasonNoSpecParsed,
		},
		{
			name:    "a host that answers 500",
			handler: func(w http.ResponseWriter, r *http.Request) { http.Error(w, "boom", http.StatusInternalServerError) },
			want:    ReasonHostUnreachable,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := newTestFetcher(t, tc.handler).FetchSource(context.Background(), "https://github.com/user/repo/tree/main/")
			require.Error(t, err)
			require.Equal(t, tc.want, SourceFailureReason(err), "%v", err)
		})
	}
}

// A silent host: the connection opens and nothing comes back before the timeout.
func TestFetchSource_ASilentHostIsUnreachable(t *testing.T) {
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	fetcher := newTestFetcher(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	fetcher.config.APITimeout = 50 * time.Millisecond
	fetcher.config.FileFetchTimeout = 50 * time.Millisecond

	_, err := fetcher.FetchSource(context.Background(), "https://github.com/user/repo/tree/main/")
	require.Error(t, err)
	require.Equal(t, ReasonHostUnreachable, SourceFailureReason(err), "%v", err)
}

// A host nothing listens on.
func TestFetchSource_AHostThatRefusesIsUnreachable(t *testing.T) {
	closed := newTestFetcher(t, http.NotFoundHandler())
	unreachable, err := url.Parse("http://127.0.0.1:1")
	require.NoError(t, err)
	closed.config.HTTPClient = &http.Client{Transport: rewriteTransport{serverURL: unreachable}}

	_, err = closed.FetchSource(context.Background(), "https://github.com/user/repo/tree/main/")
	require.Error(t, err)
	require.Equal(t, ReasonHostUnreachable, SourceFailureReason(err), "%v", err)
}

// A host that stops sending the archive partway is unreachable, not a host that served no archive:
// one that stalls past the timeout, and one that closes the connection short of the body it
// announced. The listing is rate-limited, so the archive's reason is the source's.
func TestFetchSource_AnArchiveCutOffPartwayIsUnreachable(t *testing.T) {
	tarball := buildTarballWithCommit(t, "repo-main", testCommit, map[string][]byte{
		"ethereum.json": bytes.Repeat([]byte(" "), 64<<10),
	})
	half := tarball[:len(tarball)/2]
	cases := []struct {
		name    string
		archive func(w http.ResponseWriter, r *http.Request)
	}{
		{name: "stalls past the timeout", archive: func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(half)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			<-r.Context().Done()
		}},
		{name: "closes short of the body", archive: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(tarball)))
			_, _ = w.Write(half)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fetcher := newTestFetcher(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/user/repo/tar.gz/main" {
					tc.archive(w, r)
					return
				}
				http.Error(w, "rate limited", http.StatusForbidden)
			}))
			fetcher.config.APITimeout = 200 * time.Millisecond
			fetcher.config.FileFetchTimeout = 200 * time.Millisecond

			_, err := fetcher.FetchSource(context.Background(), "https://github.com/user/repo/tree/main/")
			require.Error(t, err)
			require.Equal(t, ReasonHostUnreachable, SourceFailureReason(err), "%v", err)
		})
	}
}
