package main

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// routerPackage is the package main hands the command to.
const routerPackage = "github.com/magma-Devs/smart-router/protocol/rpcsmartrouter"

// testOnlyPackages are packages only tests may link. The router's binary carried gomock, httptest
// and its testcert until MAG-4876 moved the test code out of the production packages; the shared
// test helpers live in internal/testutil, protocol/chainlibtest and protocol/relaycoretest. Each
// entry also matches its subpackages.
var testOnlyPackages = []string{
	"github.com/golang/mock",
	"go.uber.org/mock",
	"github.com/stretchr/testify",
	"net/http/httptest",
	"net/http/internal/testcert",
	"github.com/magma-Devs/smart-router/internal/testutil",
	"github.com/magma-Devs/smart-router/protocol/chainlibtest",
	"github.com/magma-Devs/smart-router/protocol/relaycoretest",
}

// The router's binary links no test-only package: one stray import from a production file would
// put the mocks and test servers back in it, and nothing else would notice.
func TestBinary_LinksNoTestOnlyPackage(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatalf("go list -deps: %v", err)
	}
	deps := strings.Fields(string(out))
	// The router runs rpcsmartrouter, so a listing without it is not the router's, and an empty
	// one would pass every check below.
	if !slices.Contains(deps, routerPackage) {
		t.Fatalf("go list -deps listed %d packages, and not %s, which the router runs", len(deps), routerPackage)
	}
	for _, dep := range deps {
		for _, testOnly := range testOnlyPackages {
			if dep == testOnly || strings.HasPrefix(dep, testOnly+"/") {
				t.Errorf("the router's binary links %s, which only tests may import", dep)
			}
		}
	}
}
