package specfetcher

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// PRD §5.4: only the repository's URL at a full commit pins; a branch, a tag, a short commit, a fork
// or another host does not.
func TestPinnedCommit(t *testing.T) {
	const (
		repo   = "magma-devs/lava-specs"
		sha1   = "2314a5f0c3e5d1b7a9e8f6d4c2b0a19283746556"
		sha256 = "2314a5f0c3e5d1b7a9e8f6d4c2b0a192837465562314a5f0c3e5d1b7a9e8f6d4"
	)
	cases := []struct {
		name, url, want string
	}{
		{"a tree url at a full commit", "https://github.com/magma-devs/lava-specs/tree/" + sha1 + "/", sha1},
		{"no trailing slash", "https://github.com/magma-devs/lava-specs/tree/" + sha1, sha1},
		{"a path under the commit", "https://github.com/magma-devs/lava-specs/tree/" + sha1 + "/specs", sha1},
		{"the organisation's own casing", "https://github.com/Magma-Devs/lava-specs/tree/" + sha1 + "/", sha1},
		{"a SHA-256 commit", "https://github.com/magma-devs/lava-specs/tree/" + sha256 + "/", sha256},
		{"a codeload archive at a full commit", "https://codeload.github.com/magma-devs/lava-specs/tar.gz/" + sha1, sha1},

		{"the bare url, the default branch", "https://github.com/magma-devs/lava-specs", ""},
		{"a branch", "https://github.com/magma-devs/lava-specs/tree/main/", ""},
		{"a tag", "https://github.com/magma-devs/lava-specs/tree/v1.8.0/", ""},
		{"a codeload tag", "https://codeload.github.com/magma-devs/lava-specs/tar.gz/refs/tags/v1.8.0", ""},
		{"an abbreviated commit", "https://github.com/magma-devs/lava-specs/tree/" + sha1[:8] + "/", ""},
		{"a commit in capitals", "https://github.com/magma-devs/lava-specs/tree/" + strings.ToUpper(sha1) + "/", ""},
		{"a fork at a full commit", "https://github.com/someone/lava-specs/tree/" + sha1 + "/", ""},
		{"another repository at a full commit", "https://github.com/magma-devs/lava-specs-staging/tree/" + sha1 + "/", ""},
		{"plain http", "http://github.com/magma-devs/lava-specs/tree/" + sha1 + "/", ""},
		{"gitlab", "https://gitlab.com/magma-devs/lava-specs/-/tree/" + sha1 + "/", ""},
		{"not a url", "/specs", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, PinnedCommit(tc.url, repo))
		})
	}
}
