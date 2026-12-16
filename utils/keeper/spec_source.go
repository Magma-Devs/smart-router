package keeper

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	types "github.com/magma-Devs/smart-router/types/spec"
)

// SpecCommitFile is the file in a spec folder that names the lava-specs commit the folder holds. The
// image build writes it beside the specs it bundles (MAG-5601); a folder without it reports the
// commit "unknown".
const SpecCommitFile = "SPEC_COMMIT"

// ErrNoSpecParsed is a spec source in which no spec parsed (PRD §5.6's no_spec_parsed).
var ErrNoSpecParsed = errors.New("no spec parsed")

// SpecSource is what loading a local spec source found.
type SpecSource struct {
	Specs map[string]types.Spec
	// Commit is the commit the folder's SPEC_COMMIT names: "" when it has none, it names none, or the
	// source is one file.
	Commit string
	// CommitErr is a SPEC_COMMIT that names no commit. The specs still loaded: the caller decides
	// whether that stops it (a bundle the router can't name) or only leaves the commit unknown.
	CommitErr error
	// FailedFiles are the .json files that could not be read or decoded, and the subfolders that could
	// not be read, by path relative to the folder ("ethereum.json", "testnet/ethereum.json"). Their
	// siblings loaded.
	FailedFiles []string
	// FileChains names the chains each file defines, by path relative to the folder: a file that
	// fails in another source names the chains that keep their spec.
	FileChains map[string][]string
}

// LoadSpecSource loads a local spec source, a folder or one file, without expansion. A path that does
// not exist returns an error wrapping fs.ErrNotExist; a source in which nothing parses returns one
// wrapping ErrNoSpecParsed. A folder is read as GetAllSpecsFromLocalDir reads it, subfolders
// included, and a subfolder that can't be read is a failure beside the rest, not of the whole
// folder; a file that holds no spec, such as lava-specs' compatibility.json, is no failure.
func LoadSpecSource(path string) (SpecSource, error) {
	info, err := os.Stat(path)
	if err != nil {
		return SpecSource{}, fmt.Errorf("failed to stat path %s: %w", path, err)
	}
	source := SpecSource{Specs: map[string]types.Spec{}, FileChains: map[string][]string{}}
	files := []string{path}
	var failures []string
	if info.IsDir() {
		files = files[:0]
		walkErr := filepath.WalkDir(path, func(file string, entry fs.DirEntry, err error) error {
			if err != nil {
				if file == path {
					return err // the folder itself can't be read: the source fails as a whole
				}
				// As walkLocalSpecDir: an entry that can't be read is recorded, and its siblings load.
				name := relativeName(path, file)
				source.FailedFiles = append(source.FailedFiles, name)
				failures = append(failures, fmt.Sprintf("%s: %v", name, err))
				return nil
			}
			if !entry.IsDir() && strings.HasSuffix(file, ".json") {
				files = append(files, file)
			}
			return nil
		})
		if walkErr != nil {
			return SpecSource{}, fmt.Errorf("failed to read spec folder %s: %w", path, walkErr)
		}
		source.Commit, source.CommitErr = readSpecCommit(filepath.Join(path, SpecCommitFile))
		if source.CommitErr != nil && !errors.Is(source.CommitErr, errNoCommit) {
			return SpecSource{}, source.CommitErr
		}
	}
	sort.Strings(files)
	for _, file := range files {
		name := filepath.Base(file)
		if info.IsDir() {
			name = relativeName(path, file)
		}
		proposal, err := decodeProposal(file)
		if err != nil {
			source.FailedFiles = append(source.FailedFiles, name)
			failures = append(failures, fmt.Sprintf("%s: %v", name, err))
			continue
		}
		for _, spec := range proposal.Proposal.Specs {
			source.Specs[spec.Index] = spec
			source.FileChains[name] = append(source.FileChains[name], spec.Index)
		}
	}
	if len(source.Specs) == 0 {
		if len(failures) > 0 {
			return SpecSource{}, fmt.Errorf("%w in %s: %s", ErrNoSpecParsed, path, strings.Join(failures, "; "))
		}
		return SpecSource{}, fmt.Errorf("%w in %s: no spec file", ErrNoSpecParsed, path)
	}
	return source, nil
}

// relativeName is file's path relative to the folder root, slash-separated: the name a failed file
// and the chains of a file go by.
func relativeName(root, file string) string {
	rel, err := filepath.Rel(root, file)
	if err != nil {
		return filepath.Base(file)
	}
	return filepath.ToSlash(rel)
}

// errNoCommit is a SPEC_COMMIT that names no commit.
var errNoCommit = errors.New("names no commit")

// readSpecCommit reads a SPEC_COMMIT file: "" when there is none. A file that names no commit returns
// an error wrapping errNoCommit, so a broken image build does not boot on a bundle it can't name; a
// file that can't be read returns any other error.
func readSpecCommit(path string) (string, error) {
	contents, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("failed to read %s: %w", path, err)
	}
	commit := strings.TrimSpace(string(contents))
	if !isCommitID(commit) {
		return "", fmt.Errorf("%s %w: %q", path, errNoCommit, commit)
	}
	return commit, nil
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
