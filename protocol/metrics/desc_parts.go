package metrics

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
)

// DescParts is what a descriptor names: prometheus.Desc keeps these unexported, and its String is
// their only exported view.
type DescParts struct {
	Name        string
	Help        string
	ConstLabels map[string]string
	// Labels are the variable labels, in order.
	Labels []string
}

// descPattern reads prometheus.Desc.String(). TestDescPartsOf_ReadsEveryPart pins it against the
// client library's format.
var descPattern = regexp.MustCompile(`^Desc\{fqName: ("(?:[^"\\]|\\.)*"), help: ("(?:[^"\\]|\\.)*"), unit: ("(?:[^"\\]|\\.)*"), constLabels: \{(.*)\}, variableLabels: \{(.*)\}\}$`)

// constLabelPattern reads one name="value" pair of a descriptor's const labels.
var constLabelPattern = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)=("(?:[^"\\]|\\.)*")`)

// DescPartsOf reads desc's name, help and labels.
func DescPartsOf(desc *prometheus.Desc) (DescParts, error) {
	if err := desc.Err(); err != nil {
		return DescParts{}, err
	}
	text := desc.String()
	parts := descPattern.FindStringSubmatch(text)
	if parts == nil {
		return DescParts{}, fmt.Errorf("unreadable descriptor %q", text)
	}
	name, err := strconv.Unquote(parts[1])
	if err != nil {
		return DescParts{}, err
	}
	help, err := strconv.Unquote(parts[2])
	if err != nil {
		return DescParts{}, err
	}
	out := DescParts{Name: name, Help: help, Labels: []string{}}
	for _, pair := range constLabelPattern.FindAllStringSubmatch(parts[4], -1) {
		value, err := strconv.Unquote(pair[2])
		if err != nil {
			return DescParts{}, err
		}
		if out.ConstLabels == nil {
			out.ConstLabels = map[string]string{}
		}
		out.ConstLabels[pair[1]] = value
	}
	if parts[5] != "" {
		for _, label := range strings.Split(parts[5], ",") {
			// A constrained label prints as c(name).
			out.Labels = append(out.Labels, strings.TrimSuffix(strings.TrimPrefix(label, "c("), ")"))
		}
	}
	return out, nil
}
