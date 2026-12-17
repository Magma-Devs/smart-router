package specfetcher

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// slashedRefHost is one host's tree URL for the branch "release/v1" and the paths the fetch asks for.
type slashedRefHost struct {
	name        string
	treeURL     string // up to and including "tree/"
	archivePath func(ref, flatRef string) string
	listingPath func(path string) string
	listingFile string // the listing's entry for ethereum.json under specs
	rawSpecPath string // where that file is served for the branch release/v1
}

var slashedRefHosts = []slashedRefHost{
	{
		name:        "github",
		treeURL:     "https://github.com/user/repo/tree/",
		archivePath: func(ref, _ string) string { return "/user/repo/tar.gz/" + ref },
		listingPath: func(path string) string { return "/repos/user/repo/contents/" + path },
		listingFile: `[{"name": "ethereum.json", "type": "file"}]`,
		rawSpecPath: "/user/repo/release/v1/specs/ethereum.json",
	},
	{
		name:    "gitlab",
		treeURL: "https://gitlab.com/user/repo/-/tree/",
		archivePath: func(ref, flatRef string) string {
			return "/user/repo/-/archive/" + ref + "/repo-" + flatRef + ".tar.gz"
		},
		listingPath: func(string) string { return "/api/v4/projects/user/repo/repository/tree" },
		listingFile: `[{"name": "ethereum.json", "type": "blob", "path": "specs/ethereum.json"}]`,
		rawSpecPath: "/api/v4/projects/user/repo/repository/files/specs/ethereum.json/raw",
	},
}

// recordPaths appends every requested path to paths before next answers it.
func recordPaths(paths *[]string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*paths = append(*paths, r.URL.Path)
		next.ServeHTTP(w, r)
	})
}

func TestFetchSource_ATreeURLsBranchMayHoldSlashes(t *testing.T) {
	for _, host := range slashedRefHosts {
		release := host.archivePath("release", "release")
		releaseV1 := host.archivePath("release/v1", "release-v1")

		for _, tc := range []struct {
			name, tree, want string
		}{
			{name: "at the root", tree: "release/v1", want: "ROOT"},
			{name: "at the root, the slash escaped", tree: "release%2Fv1", want: "ROOT"},
			{name: "in a folder", tree: "release/v1/specs", want: "ETH1"},
			{name: "in a nested folder", tree: "release/v1/specs/deep", want: "DEEP"},
		} {
			t.Run(host.name+" "+tc.name, func(t *testing.T) {
				tarball := buildTarball(t, "repo-release-v1", map[string][]byte{
					"root.json":          specProposalJSON("ROOT"),
					"specs/eth.json":     specProposalJSON("ETH1"),
					"specs/deep/in.json": specProposalJSON("DEEP"),
				})
				var paths []string
				fetcher := newTestFetcher(t, recordPaths(&paths, serveAt(releaseV1, tarball)))

				result, err := fetcher.FetchSource(context.Background(), host.treeURL+tc.tree)
				require.NoError(t, err)
				require.Len(t, result.Specs, 1)
				require.Contains(t, result.Specs, tc.want)
				require.Equal(t, []string{release, releaseV1}, paths, "archives only, the shortest ref first")
			})
		}
	}
}

// A ref the host has is never read as part of a longer one, whatever else the host would serve.
func TestFetchSource_TheShortestRefTheHostHasIsRead(t *testing.T) {
	for _, host := range slashedRefHosts {
		main := host.archivePath("main", "main")

		t.Run(host.name+" the folder is there", func(t *testing.T) {
			tarball := buildTarball(t, "repo-main", map[string][]byte{"specs/eth.json": specProposalJSON("ETH1")})
			var paths []string
			fetcher := newTestFetcher(t, recordPaths(&paths, serveAt(main, tarball)))

			result, err := fetcher.FetchSource(context.Background(), host.treeURL+"main/specs")
			require.NoError(t, err)
			require.Contains(t, result.Specs, "ETH1")
			require.Equal(t, []string{main}, paths)
		})

		t.Run(host.name+" the folder is not", func(t *testing.T) {
			tarball := buildTarball(t, "repo-main", map[string][]byte{"root.json": specProposalJSON("ROOT")})
			var paths []string
			fetcher := newTestFetcher(t, recordPaths(&paths, serveAt(main, tarball)))

			_, err := fetcher.FetchSource(context.Background(), host.treeURL+"main/no/folder")
			require.Equal(t, ReasonNoSpecParsed, SourceFailureReason(err))
			require.Equal(t, []string{main, host.listingPath("no/folder")}, paths)
		})
	}
}

// The listing finds the same branch when the host serves no archive: it answers 404 for every one, or
// something that is no archive (a private repository's sign-in page).
func TestFetchSource_TheListingReadsASlashedBranch(t *testing.T) {
	for _, host := range slashedRefHosts {
		for _, archives := range []struct {
			name   string
			status int
		}{
			{"every archive is a 404", http.StatusNotFound},
			{"every archive is a page", http.StatusOK},
		} {
			t.Run(host.name+" "+archives.name, func(t *testing.T) {
				fetcher := newTestFetcher(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					query := r.URL.Query()
					switch {
					case r.URL.Path == host.rawSpecPath:
						_, _ = w.Write(specProposalJSON("ETH1"))
					case r.URL.Path == host.listingPath("specs") && query.Get("ref") == "release/v1" &&
						(host.name == "github" || query.Get("path") == "specs"):
						_, _ = w.Write([]byte(host.listingFile))
					case query.Has("ref"):
						http.NotFound(w, r)
					default:
						w.WriteHeader(archives.status)
						_, _ = w.Write([]byte("<html>sign in</html>"))
					}
				}))

				result, err := fetcher.FetchSource(context.Background(), host.treeURL+"release/v1/specs")
				require.NoError(t, err)
				require.Contains(t, result.Specs, "ETH1")
			})
		}
	}
}

func TestFetchSource_NoRefOfATreeURLExists(t *testing.T) {
	for _, host := range slashedRefHosts {
		t.Run(host.name, func(t *testing.T) {
			_, err := newTestFetcher(t, http.NotFoundHandler()).FetchSource(context.Background(), host.treeURL+"release/v1/specs")
			require.Equal(t, ReasonRefNotFound, SourceFailureReason(err))
			require.ErrorContains(t, err, "refs tried: release, release/v1, release/v1/specs;")
		})
		// The archive stops at the first ref when the host serves a page, and the listing goes on to the
		// longer ones: the error names every ref either asked for.
		t.Run(host.name+" the archive is a page", func(t *testing.T) {
			fetcher := newTestFetcher(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Has("ref") {
					http.NotFound(w, r)
					return
				}
				_, _ = w.Write([]byte("<html>sign in</html>"))
			}))
			_, err := fetcher.FetchSource(context.Background(), host.treeURL+"release/v1/specs")
			require.Equal(t, ReasonNotArchive, SourceFailureReason(err))
			require.ErrorContains(t, err, "refs tried: release, release/v1, release/v1/specs;")
		})
	}
}

// A host that stops answering ends the search: no longer ref is asked for, and the failure is the
// host's, not a missing ref's.
func TestFetchSource_AHostThatFailsEndsTheSearch(t *testing.T) {
	for _, host := range slashedRefHosts {
		t.Run(host.name, func(t *testing.T) {
			release := host.archivePath("release", "release")
			var paths []string
			fetcher := newTestFetcher(t, recordPaths(&paths, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == release {
					http.NotFound(w, r)
					return
				}
				http.Error(w, "boom", http.StatusServiceUnavailable)
			})))

			_, err := fetcher.FetchSource(context.Background(), host.treeURL+"release/v1/specs/deep")
			require.Equal(t, ReasonHostUnreachable, SourceFailureReason(err))
			require.Equal(t, []string{release, host.archivePath("release/v1", "release-v1"), host.listingPath("specs/deep")}, paths)
		})
	}
}

// The fetch guesses where a tree url's ref ends, so it says which ref and path it read: a tag
// "release" beside a branch "release/v1" is read as the tag, and this line is how a reader sees it.
func TestFetchSource_SaysWhichRefAndPathItRead(t *testing.T) {
	for _, host := range slashedRefHosts {
		t.Run(host.name+" from the archive", func(t *testing.T) {
			read := captureReadAs(t)
			tarball := buildTarball(t, "repo-release-v1", map[string][]byte{"specs/eth.json": specProposalJSON("ETH1")})
			fetcher := newTestFetcher(t, serveAt(host.archivePath("release/v1", "release-v1"), tarball))

			_, err := fetcher.FetchSource(context.Background(), host.treeURL+"release/v1/specs")
			require.NoError(t, err)
			require.Equal(t, []string{"user/repo release/v1 specs"}, read())
		})

		t.Run(host.name+" from the listing", func(t *testing.T) {
			read := captureReadAs(t)
			fetcher := newTestFetcher(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				query := r.URL.Query()
				switch {
				case r.URL.Path == host.rawSpecPath:
					_, _ = w.Write(specProposalJSON("ETH1"))
				case r.URL.Path == host.listingPath("specs") && query.Get("ref") == "release/v1" &&
					(host.name == "github" || query.Get("path") == "specs"):
					_, _ = w.Write([]byte(host.listingFile))
				default:
					http.NotFound(w, r)
				}
			}))

			_, err := fetcher.FetchSource(context.Background(), host.treeURL+"release/v1/specs")
			require.NoError(t, err)
			require.Equal(t, []string{"user/repo release/v1 specs"}, read())
		})
	}

	t.Run("a tree url with no path says nothing", func(t *testing.T) {
		read := captureReadAs(t)
		host := slashedRefHosts[0]
		tarball := buildTarball(t, "repo-main", map[string][]byte{"root.json": specProposalJSON("ROOT")})
		fetcher := newTestFetcher(t, serveAt(host.archivePath("main", "main"), tarball))

		_, err := fetcher.FetchSource(context.Background(), host.treeURL+"main")
		require.NoError(t, err)
		require.Empty(t, read())
	})
}

// captureReadAs records the router's log lines until the test ends, and returns a reader of the
// "read as" lines among them, each as "<repo> <ref> <path>".
func captureReadAs(t *testing.T) func() []string {
	t.Helper()
	var mu sync.Mutex
	var buf bytes.Buffer
	t.Cleanup(utils.SetStdLogger(zerolog.New(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	}))))
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		var lines []string
		for _, line := range bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n")) {
			var entry map[string]any
			if json.Unmarshal(line, &entry) != nil || entry["message"] != "Read the tree url's specs at this ref and path" {
				continue
			}
			lines = append(lines, fmt.Sprintf("%v %v %v", entry["repo"], entry["ref"], entry["path"]))
		}
		return lines
	}
}

type writerFunc func(p []byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
