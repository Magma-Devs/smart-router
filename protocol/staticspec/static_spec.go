package staticspec

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/specvalidate"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	speckeeper "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/specfetcher"
)

// expandCommaSeparatedPaths takes a slice of paths (from StringArray flag) and expands
// any comma-separated values within each element. This allows users to specify multiple
// local files either as separate flags or as comma-separated values:
//
//	--use-static-spec file1.json --use-static-spec file2.json
//	--use-static-spec file1.json,file2.json
//	--use-static-spec file1.json,file2.json --use-static-spec file3.json
//
// Note: Comma-separated values are only supported for local files, not for remote URLs.
func expandCommaSeparatedPaths(specPaths []string) []string {
	var expanded []string
	for _, path := range specPaths {
		// Skip empty paths
		if path == "" {
			continue
		}

		// If it's a remote URL, don't split by comma (URLs may contain commas in query params)
		if specfetcher.IsRemoteRepoURL(path) {
			expanded = append(expanded, path)
			continue
		}

		// Split by comma for local paths
		parts := strings.Split(path, ",")
		for _, part := range parts {
			trimmed := strings.TrimSpace(part)
			if trimmed != "" {
				expanded = append(expanded, trimmed)
			}
		}
	}
	return expanded
}

// LoadReport is what loading an endpoint's spec decided beside the spec itself, for the gauges the
// router writes at boot.
type LoadReport struct {
	// WriteLock is what the write-method lock forced (smartrouter_spec_lock_enforced).
	WriteLock speckeeper.WriteLockReport
	// Policy is the boot check of the chain's `errors` section and the sections it imports
	// (smartrouter_spec_policy_fallback, smartrouter_spec_errors_section_dropped_total).
	Policy specvalidate.ChainResult
	// SourceFileFailed says the chain's file failed in a loaded source and no later source loaded it,
	// so it kept the spec it had before (PRD §5.6): the policy gauges carry ReasonSourceFileFailed.
	SourceFileFailed bool
}

// PolicyFallbackReason is the reason smartrouter_spec_policy_fallback is 1 for the endpoint's chain:
// the validator's, then a failed source file's, "" when neither.
func (r LoadReport) PolicyFallbackReason() string {
	if r.Policy.Fallback() {
		return r.Policy.Reason
	}
	if r.SourceFileFailed {
		return ReasonSourceFileFailed
	}
	return ""
}

// PolicyFallbackReasons are the reasons smartrouter_spec_policy_fallback writes for every chain at
// boot, zeros included: the validator's, and a failed source file's.
var PolicyFallbackReasons = append(append([]string(nil), specvalidate.Reasons...), ReasonSourceFileFailed)

// Load sets chainParser's spec to rpcEndpoint's chain, loaded from specPaths and aggregated, then
// expanded from them (LoadSpecFromCatalog). It has no bundle: the health and test commands, which
// take their specs from --use-static-spec alone. Sources are processed in order; later sources
// override earlier ones for the same chain ID.
//
// It supports:
//   - Remote repositories (GitHub/GitLab) - detected automatically by URL pattern
//   - Local directories - all JSON files in the directory are loaded
//   - Local files - single JSON file or comma-separated list of files
//
// Local files can be specified either as separate flags or comma-separated:
//
//	--use-static-spec file1.json --use-static-spec file2.json
//	--use-static-spec file1.json,file2.json
//
// For remote repositories, the appropriate token (githubToken or gitlabToken) is used for authentication.
func Load(ctx context.Context, chainParser chainlib.ChainParser, specPaths []string, rpcEndpoint routersession.RPCEndpoint, githubToken string, gitlabToken string) (LoadReport, error) {
	if len(expandCommaSeparatedPaths(specPaths)) == 0 {
		return LoadReport{}, utils.FormatError("no spec paths provided", nil,
			utils.LogAttr("chain_id", rpcEndpoint.ChainID))
	}
	catalog, err := LoadSpecCatalog(ctx, "", specPaths, githubToken, gitlabToken)
	if err != nil {
		return LoadReport{}, err
	}
	return LoadSpecFromCatalog(chainParser, catalog, rpcEndpoint)
}

// LoadSpecFromCatalog expands the endpoint's spec from the catalog with the write-method lock applied
// (speckeeper.ExpandSpecWithWriteLock), checks the chain's error policy (specvalidate.Chain) and
// reports both. A chain whose policy fails loads without its `errors` section: it runs on the
// router's own rules, logged as reduced coverage (PRD §5.6).
func LoadSpecFromCatalog(chainParser chainlib.ChainParser, catalog *SpecCatalog, rpcEndpoint routersession.RPCEndpoint) (LoadReport, error) {
	// Expand the requested spec with its dependencies, over a copy of the chain and the specs it
	// imports: the router's endpoints boot at once from one catalog.
	specs, err := expansionCopy(catalog.Specs, rpcEndpoint.ChainID)
	if err != nil {
		return LoadReport{}, utils.FormatError("failed copying spec for expansion", err,
			utils.LogAttr("chain_id", rpcEndpoint.ChainID))
	}
	spec, writeLock, err := speckeeper.ExpandSpecWithWriteLock(specs, rpcEndpoint.ChainID)
	if err != nil {
		return LoadReport{}, utils.FormatError("failed expanding spec", err,
			utils.LogAttr("chain_id", rpcEndpoint.ChainID),
			utils.LogAttr("available_specs", len(catalog.Specs)))
	}

	utils.FormatInfo("Successfully loaded and expanded spec from aggregated sources",
		utils.LogAttr("chain_id", spec.Index),
		utils.LogAttr("total_sources", len(catalog.Sources)),
		utils.LogAttr("total_specs_loaded", len(catalog.Specs)))

	// A chain takes its family from its spec's imports, so the families are registered from the
	// catalog just loaded, before the parser reads its own (SetSpec) and before any reply is
	// classified (MAG-5246).
	common.RegisterChainFamilies(catalog.Specs)
	if _, ok := common.GetChainFamily(rpcEndpoint.ChainID); !ok {
		// No family's own rows apply to its replies. Its REST replies are still read by every node
		// software's REST rows, as every chain's were before MAG-5253 (chainInterfaceErrorMappings).
		utils.FormatWarning("Chain has no chain family: no family's own error rows apply to its replies, and its REST replies are read by every node software's REST rows", nil,
			utils.LogAttr("chain_id", rpcEndpoint.ChainID))
	}
	// Beside its family, whether the chain serves EVM JSON-RPC, from its spec as the parser reads it:
	// a chain of any family whose spec enables eth_sendRawTransaction reads the EVM node software's
	// rows (MAG-5489).
	common.RegisterEVMJSONRPCChain(*spec)

	// One choice per chain before it serves (PRD §5.6): a section that fails, its own or one it
	// imports, never reaches the parser, and the chain runs on the router's own rules.
	policy := specvalidate.Chain(catalog.Specs, rpcEndpoint.ChainID)
	if policy.Fallback() {
		findings := make([]string, 0, len(policy.Findings))
		for _, finding := range policy.Findings {
			findings = append(findings, finding.LogString())
		}
		utils.FormatWarning("Chain's errors section failed validation: the chain runs on the router's own error rules (reduced coverage)", nil,
			utils.LogAttr("chain_id", rpcEndpoint.ChainID),
			utils.LogAttr("api_interface", rpcEndpoint.ApiInterface),
			utils.LogAttr("reason", policy.Reason),
			utils.LogAttr("findings", strings.Join(findings, "; ")))
		// Not nil: a nil section is "none of its own, inherit the parents'", and expansion leaves the
		// chain's own section in place, so a reader resolving inheritance would bring the parents'
		// rows back. The refused section inherits nothing, rows or shapes (MAG-5606 reads it).
		spec.Errors = spectypes.RefusedErrorsSection()
	}
	// The chain's error policy, from the effective section expansion left on the spec (PRD §2.5,
	// MAG-5606): counted beside the router's own rows on every node error, acting only where the
	// switch lets it (MAG-5609). Only bundled rows act (PRD §5.4): with a bundle every chain's
	// section is the bundled one (LoadSpecCatalog), whatever source its apis came from; without
	// one, a router run outside its image, the sources' rows are counted and never used.
	common.RegisterChainErrorPolicy(rpcEndpoint.ChainID, common.NewChainErrorPolicy(rpcEndpoint.ChainID, spec.Errors, catalog.Bundled))
	// The chain's opt-in to reading its REST reads' and writes' 2xx replies as JSON only, from the same
	// effective section, whatever stage the rows are at (MAG-5254, MAG-6260,
	// common.RegisterChainPlainText).
	common.RegisterChainPlainText(rpcEndpoint.ChainID, spec.Errors, catalog.Bundled)

	chainParser.SetSpec(*spec)
	return LoadReport{WriteLock: writeLock, Policy: policy, SourceFileFailed: catalog.FailedFileChains[rpcEndpoint.ChainID]}, nil
}

// ExpandedSpec is chainID's spec expanded over the catalog's, as LoadSpecFromCatalog expands it,
// with none of its registrations: for a reader that needs what the spec declares, such as its
// internal paths, before the chain's endpoint boots.
func ExpandedSpec(catalog *SpecCatalog, chainID string) (*spectypes.Spec, error) {
	specs, err := expansionCopy(catalog.Specs, chainID)
	if err != nil {
		return nil, err
	}
	spec, _, err := speckeeper.ExpandSpecWithWriteLock(specs, chainID)
	return spec, err
}

// expansionCopy is the specs one endpoint expands its chain over: the catalog's, with the api
// collections of the chain and of every spec it imports, directly or not, copied. Expansion rewrites
// the collections it walks in place (DoExpandSpec: Expand clears InheritanceApis, CombineWithOthers
// rewrites Apis, Headers and the rest), and the router's endpoints boot at once from one catalog, so
// each one expands its own copy and the catalog stays as it loaded. Before the catalog, each endpoint
// decoded its own specs; this is the same copy, made from memory. The errors section is shared:
// expansion leaves it as written.
func expansionCopy(specs map[string]spectypes.Spec, chainID string) (map[string]spectypes.Spec, error) {
	copied := make(map[string]spectypes.Spec, len(specs))
	for index, spec := range specs {
		copied[index] = spec
	}
	seen := map[string]bool{}
	var walk func(index string) error
	walk = func(index string) error {
		if seen[index] {
			return nil
		}
		seen[index] = true
		spec, ok := specs[index]
		if !ok {
			return nil // expansion names the missing spec
		}
		collections, err := copyCollections(spec.ApiCollections)
		if err != nil {
			return utils.FormatError("failed copying api collections", err, utils.LogAttr("chain_id", index))
		}
		spec.ApiCollections = collections
		spec.Imports = append([]string(nil), spec.Imports...)
		copied[index] = spec
		for _, imported := range spec.Imports {
			if err := walk(imported); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(chainID); err != nil {
		return nil, err
	}
	return copied, nil
}

// copyCollections deep-copies api collections through their JSON form, the form the spec files
// decode from: every field of an ApiCollection and of what it holds is a JSON field.
func copyCollections(collections []*spectypes.ApiCollection) ([]*spectypes.ApiCollection, error) {
	if collections == nil {
		return nil, nil
	}
	raw, err := json.Marshal(collections)
	if err != nil {
		return nil, err
	}
	var copied []*spectypes.ApiCollection
	if err := json.Unmarshal(raw, &copied); err != nil {
		return nil, err
	}
	return copied, nil
}
