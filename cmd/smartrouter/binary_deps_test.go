package main

import (
	"os/exec"
	"strings"
	"testing"
)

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
	if len(deps) < 100 {
		t.Fatalf("go list -deps listed %d packages; the router links several hundred, so the listing is broken", len(deps))
	}
	for _, dep := range deps {
		for _, testOnly := range testOnlyPackages {
			if dep == testOnly || strings.HasPrefix(dep, testOnly+"/") {
				t.Errorf("the router's binary links %s, which only tests may import", dep)
			}
		}
	}
}
