package specfetcher

import (
	"errors"
	"net/http"

	types "github.com/magma-Devs/smart-router/types/spec"
)

// The reasons a spec source fails as a whole (PRD §5.6). A router with a bundle then boots on it and
// counts smartrouter_spec_source_fallback_total{reason} (MAG-5601); one without, as the released
// image runs, stops.
const (
	// ReasonHostUnreachable: no answer from the host (connection refused, DNS, timeout), an HTTP
	// status other than 404, or a body the host stopped sending partway. The router also counts a
	// local path it may not read under it.
	ReasonHostUnreachable = "host_unreachable"
	// ReasonRefNotFound: the host answered 404, or a local path does not exist.
	ReasonRefNotFound = "ref_not_found"
	// ReasonNotArchive: the archive the host served is not a gzipped tarball, or its listing is not
	// the listing JSON.
	ReasonNotArchive = "not_archive"
	// ReasonNoSpecParsed: the source was read, but no spec in it parsed.
	ReasonNoSpecParsed = "no_spec_parsed"
)

// SourceFallbackReasons lists every reason, for the gauges the router writes at boot, zeros included.
var SourceFallbackReasons = []string{ReasonHostUnreachable, ReasonRefNotFound, ReasonNotArchive, ReasonNoSpecParsed}

// SourceError is a spec source that failed as a whole, with its reason.
type SourceError struct {
	Reason string
	Err    error
}

func (e *SourceError) Error() string { return e.Reason + ": " + e.Err.Error() }

func (e *SourceError) Unwrap() error { return e.Err }

// NewSourceError is err as a whole-source failure for reason.
func NewSourceError(reason string, err error) error {
	return &SourceError{Reason: reason, Err: err}
}

// SourceFailureReason is the reason err names, or "" when err is no SourceError.
func SourceFailureReason(err error) string {
	var sourceErr *SourceError
	if errors.As(err, &sourceErr) {
		return sourceErr.Reason
	}
	return ""
}

// statusReason is the reason an HTTP status other than 200 stands for: a 404 is a missing ref, any
// other status a host that did not serve the source.
func statusReason(status int) string {
	if status == http.StatusNotFound {
		return ReasonRefNotFound
	}
	return ReasonHostUnreachable
}

// Result is what one fetch of a repository found.
type Result struct {
	Specs map[string]types.Spec
	// Commit is the commit the repository archive names: the pax global header `git archive`
	// writes, which GitHub's and GitLab's archives carry. Empty when the archive names none or the
	// listing API served the specs.
	Commit string
	// FailedFiles are the spec files that could not be read or parsed, by file name
	// ("ethereum.json"): the fetch reads only the folder's direct children, so the name is the path
	// in the folder, as keeper.SpecSource names a local folder's files. Their siblings loaded.
	FailedFiles []string
}
