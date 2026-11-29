package main

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// module is this repository's module path.
const module = "github.com/magma-Devs/smart-router"

// testingImportersAllowed are the packages a binary may link though they import "testing".
var testingImportersAllowed = map[string]string{
	"github.com/gofiber/fiber/v2/utils": "fiber keeps its AssertEqual test helper beside the helpers fiber itself calls",
}

// testOnlyPackages are packages only tests may link that do not import "testing", so the rule
// that reads imports cannot see them. internal/testutil, utils/testcert and utils/testnet import
// "testing", so that rule covers them. Each entry also matches its subpackages.
var testOnlyPackages = []string{
	"github.com/golang/mock",
	"go.uber.org/mock",
	"github.com/stretchr/testify",
	"net/http/httptest",
	"net/http/internal/testcert",
	module + "/protocol/chainlibtest",
	module + "/protocol/relaycoretest",
}

// No binary this module builds links test code: one stray import from a production file would
// put mocks, test servers or test certificates in it, and nothing else would notice. A package
// that imports "testing" outside a _test.go file is test code, so every package a binary links is
// read for that import, and a new test helper is covered with no list to keep. The router's
// binary carried gomock, httptest and its testcert until MAG-4876 moved the test code out.
func TestBinaries_LinkNoTestOnlyPackage(t *testing.T) {
	binaries := goList(t, "-f", `{{if eq .Name "main"}}{{.ImportPath}}{{end}}`, module+"/...")
	if !slices.Contains(binaries, module+"/cmd/smartrouter") {
		t.Fatalf("the module's main packages, as go list reads them, leave out the router: %q", binaries)
	}

	for _, binary := range binaries {
		t.Run(strings.TrimPrefix(binary, module+"/"), func(t *testing.T) {
			// Each line is a package the binary links, then the packages it imports.
			linked := goList(t, "-deps", "-f", `{{.ImportPath}}{{range .Imports}} {{.}}{{end}}`, binary)
			// go list -deps names the binary itself among them, so a listing without it is not the
			// binary's, and an empty one would pass every check below.
			if !slices.ContainsFunc(linked, func(line string) bool { return strings.Fields(line)[0] == binary }) {
				t.Fatalf("go list -deps %s listed %d packages, and not %s itself", binary, len(linked), binary)
			}
			for _, line := range linked {
				fields := strings.Fields(line)
				pkg, imports := fields[0], fields[1:]
				if slices.Contains(imports, "testing") && testingImportersAllowed[pkg] == "" {
					t.Errorf("%s links %s, which imports \"testing\": test code belongs in a _test.go file", binary, pkg)
				}
				for _, testOnly := range testOnlyPackages {
					if pkg == testOnly || strings.HasPrefix(pkg, testOnly+"/") {
						t.Errorf("%s links %s, which only tests may import", binary, pkg)
					}
				}
			}
		})
	}
}

// goList runs go list with args and returns its output's lines that are not empty.
func goList(t *testing.T, args ...string) []string {
	t.Helper()
	out, err := exec.Command("go", append([]string{"list"}, args...)...).Output()
	if err != nil {
		t.Fatalf("go list %s: %v", strings.Join(args, " "), err)
	}
	return slices.DeleteFunc(strings.Split(string(out), "\n"), func(line string) bool { return strings.TrimSpace(line) == "" })
}
