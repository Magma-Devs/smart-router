package specfetcher

import "strings"

// PinnedCommit is the commit rawURL pins in the GitHub repository repo ("owner/name", in any case):
// the URL's ref, when the URL is that repository on github.com, as a tree or a codeload URL, and the
// ref is a full commit id (40 or 64 lowercase hex digits). It is "" for any other URL: the default
// branch, a branch, a tag, an abbreviated commit, another repository, a fork included, or another
// host. A branch moves, and a URL can't tell a tag from a branch, so neither pins (PRD §5.4).
//
// The commit is read from the URL alone, never from what the host served, so a URL pins the same
// commit whatever the fetch found. A URL can't show that the repository's main branch holds the
// commit: GitHub serves every commit of the repository's network under its URL, an open pull
// request's head and a fork's commits included. That is checked where the deployment pins it.
func PinnedCommit(rawURL, repo string) string {
	info, err := ParseRepoURL(rawURL)
	if err != nil || info.Provider != ProviderGitHub || info.Host != "https://github.com" {
		return ""
	}
	if !strings.EqualFold(info.ProjectPath, repo) || !isCommitID(info.Branch) {
		return ""
	}
	return info.Branch
}
