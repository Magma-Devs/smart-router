// specvalidate checks the `errors` sections of chain specs against the contract the router
// enforces (PRD §4, MAG-5604), and exports the write-method table lava-specs' stateful check reads
// (PRD §4.5). lava-specs CI and the router's own CI run the same rules: the router's.
//
//	specvalidate [-json] PATH...    every spec under PATH (a proposal file or a directory)
//	specvalidate write-methods      the write-method table, as JSON
//	specvalidate rows [-json] [-base BASE] PATH...
//	                                the generated row tests (PRD §8.2, MAG-5847) on every enabled
//	                                chain, or with -base only on the chains whose effective policy,
//	                                interfaces, enabled flag, boot result or family differs from
//	                                BASE's; -json prints every case
//
// Exit status: 0 clean, 1 findings (for rows, a row with a problem: a positive reply it can't win,
// a reply or near-miss that can't be built), 2 a path that could not be read, a spec file that could
// not be read or decoded, or no spec at all. A file that does not decode is reported on stderr and
// the others are still validated, so its siblings' findings print beside it, and the exit is 2.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/specvalidate"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/keeper"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 && args[0] == "write-methods" {
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(keeper.WriteMethods()); err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
		return 0
	}
	if len(args) > 0 && args[0] == "rows" {
		return runRows(args[1:], stdout, stderr)
	}
	flags := flag.NewFlagSet("specvalidate", flag.ContinueOnError)
	flags.SetOutput(stderr)
	asJSON := flags.Bool("json", false, "print the findings as a JSON array")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() == 0 {
		fmt.Fprintln(stderr, "usage: specvalidate [-json] PATH... | specvalidate write-methods | specvalidate rows [-json] [-base BASE] PATH...")
		return 2
	}
	loaded, unreadable, ok := load(flags.Args(), stderr)
	if !ok {
		return 2
	}
	findings := specvalidate.Validate(loaded)
	if *asJSON {
		if findings == nil {
			findings = []specvalidate.Finding{}
		}
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		_ = encoder.Encode(findings)
	} else {
		for _, finding := range findings {
			fmt.Fprintln(stdout, finding.String())
		}
	}
	if unreadable > 0 {
		fmt.Fprintf(stderr, "%d spec file(s) could not be read or decoded\n", unreadable)
		return 2
	}
	if len(findings) > 0 {
		return 1
	}
	return 0
}

// load reads every spec under paths, a later path winning for the same index. unreadable counts the
// files that could not be read or decoded, each named on stderr; ok is false when a path can't be
// listed, or when no spec and no file was found at all.
func load(paths []string, stderr io.Writer) (loaded map[string]specvalidate.Loaded, unreadable int, ok bool) {
	loaded = map[string]specvalidate.Loaded{}
	for _, path := range paths {
		specs, failed, err := specvalidate.LoadPathReporting(path)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return nil, 0, false
		}
		for _, fileErr := range failed {
			fmt.Fprintln(stderr, fileErr)
		}
		unreadable += len(failed)
		for index, entry := range specs {
			loaded[index] = entry
		}
	}
	if len(loaded) == 0 && unreadable == 0 {
		// A catalog that moved, or a checkout that left no spec: nothing validated is no pass.
		fmt.Fprintln(stderr, "no spec found under", strings.Join(paths, ", "))
		return nil, 0, false
	}
	return loaded, unreadable, true
}

func specsOf(loaded map[string]specvalidate.Loaded) map[string]spectypes.Spec {
	specs := make(map[string]spectypes.Spec, len(loaded))
	for index, entry := range loaded {
		specs[index] = entry.Spec
	}
	return specs
}

// runRows is `specvalidate rows`: the generated row tests (PRD §8.2, MAG-5847). Each row with a
// problem prints with its chain and the spec that declares it; -json prints every row's cases, the
// winning row, verdict, class, reason and write verdict of each reply.
func runRows(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("specvalidate rows", flag.ContinueOnError)
	flags.SetOutput(stderr)
	asJSON := flags.Bool("json", false, "print every row's cases as a JSON array")
	basePath := flags.String("base", "", "the specs before the change (a file or directory): test only the chains whose effective policy, interfaces, enabled flag, boot result or family differs")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() == 0 {
		fmt.Fprintln(stderr, "usage: specvalidate rows [-json] [-base BASE] PATH...")
		return 2
	}
	loaded, unreadable, ok := load(flags.Args(), stderr)
	if !ok {
		return 2
	}
	head := specsOf(loaded)
	var results []specvalidate.RowTestResult
	if *basePath != "" {
		base, baseUnreadable, ok := load([]string{*basePath}, stderr)
		if !ok {
			return 2
		}
		unreadable += baseUnreadable
		results = specvalidate.RowTestsAgainst(specsOf(base), head)
	} else {
		results = specvalidate.RowTests(head, specvalidate.RowTestChains(head))
	}

	failing, cases := 0, 0
	chains := map[string]bool{}
	for _, result := range results {
		chains[result.Chain] = true
		cases += len(result.Cases)
		if len(result.Problems) == 0 {
			continue
		}
		failing++
		if *asJSON {
			continue
		}
		changed := ""
		if result.Changed {
			changed = ", changed"
		}
		for _, problem := range result.Problems {
			fmt.Fprintf(stdout, "%s %s (declared in %s%s): %s\n", result.Chain, result.Row, result.DeclaredIn, changed, problem)
		}
	}
	if *asJSON {
		if results == nil {
			results = []specvalidate.RowTestResult{}
		}
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		_ = encoder.Encode(results)
	}
	fmt.Fprintf(stderr, "row tests: %d rows on %d chains, %d cases, %d rows with a problem\n", len(results), len(chains), cases, failing)
	if unreadable > 0 {
		fmt.Fprintf(stderr, "%d spec file(s) could not be read or decoded\n", unreadable)
		return 2
	}
	if failing > 0 {
		return 1
	}
	return 0
}
