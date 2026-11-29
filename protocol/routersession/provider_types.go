package routersession

import (
	"fmt"
	"sort"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

type NetworkAddressData struct {
	Address    string `yaml:"address,omitempty" json:"address,omitempty" mapstructure:"address,omitempty"` // HOST:PORT
	KeyPem     string `yaml:"key-pem,omitempty" json:"key-pem,omitempty" mapstructure:"key-pem"`
	CertPem    string `yaml:"cert-pem,omitempty" json:"cert-pem,omitempty" mapstructure:"cert-pem"`
	DisableTLS bool   `yaml:"disable-tls,omitempty" json:"disable-tls,omitempty" mapstructure:"disable-tls"`
}

type RPCProviderEndpoint struct {
	NetworkAddress NetworkAddressData `yaml:"network-address,omitempty" json:"network-address,omitempty" mapstructure:"network-address,omitempty"`
	ChainID        string             `yaml:"chain-id,omitempty" json:"chain-id,omitempty" mapstructure:"chain-id"` // spec chain identifier
	ApiInterface   string             `yaml:"api-interface,omitempty" json:"api-interface,omitempty" mapstructure:"api-interface"`
	NodeUrls       []common.NodeUrl   `yaml:"node-urls,omitempty" json:"node-urls,omitempty" mapstructure:"node-urls"`
	Name           string             `yaml:"provider-name,omitempty" json:"provider-name,omitempty" mapstructure:"provider-name"`
}

// RPCStaticProviderEndpoint extends RPCProviderEndpoint with additional fields for static providers
// This allows us to add functionality without modifying the original protobuf-derived type
type RPCStaticProviderEndpoint struct {
	NetworkAddress NetworkAddressData `yaml:"network-address,omitempty" json:"network-address,omitempty" mapstructure:"network-address,omitempty"`
	ChainID        string             `yaml:"chain-id,omitempty" json:"chain-id,omitempty" mapstructure:"chain-id"` // spec chain identifier
	ApiInterface   string             `yaml:"api-interface,omitempty" json:"api-interface,omitempty" mapstructure:"api-interface"`
	NodeUrls       []common.NodeUrl   `yaml:"node-urls,omitempty" json:"node-urls,omitempty" mapstructure:"node-urls"`
	Name           string             `yaml:"name,omitempty" json:"name,omitempty" mapstructure:"name,omitempty"`
	// Stake is an optional stake amount used for provider selection scoring in static-provider tests.
	// If omitted, it is treated as 0 so the weight calculator can apply the legacy
	// "static provider boost" behavior (instead of using an explicit stake value).
	Stake int64 `yaml:"stake,omitempty" json:"stake,omitempty" mapstructure:"stake,omitempty"`
	// GroupLabel is an optional, deployment-defined provider-group identifier (e.g. "tier-1", "external")
	// used by cross-validation group-diversity policies to require a quorum span N distinct groups.
	// Empty means the provider belongs to the implicit common.DefaultProviderGroup; it has no effect unless a
	// per-method policy sets a group-diversity requirement.
	GroupLabel string `yaml:"group-label,omitempty" json:"group-label,omitempty" mapstructure:"group-label,omitempty"`
}

// ToBase returns the base RPCProviderEndpoint (for compatibility with existing code)
func (ext *RPCStaticProviderEndpoint) ToBase() *RPCProviderEndpoint {
	return &RPCProviderEndpoint{
		NetworkAddress: ext.NetworkAddress,
		ChainID:        ext.ChainID,
		ApiInterface:   ext.ApiInterface,
		NodeUrls:       ext.NodeUrls,
	}
}

// Validate checks if the RPCStaticProviderEndpoint has valid configuration
func (ext *RPCStaticProviderEndpoint) Validate() error {
	if ext.Name == "" {
		return fmt.Errorf("provider name cannot be empty")
	}
	if len(ext.NodeUrls) == 0 {
		return fmt.Errorf("provider must have at least one node URL")
	}
	if ext.ChainID == "" {
		return fmt.Errorf("provider chain-id cannot be empty")
	}
	if ext.ApiInterface == "" {
		return fmt.Errorf("provider api-interface cannot be empty")
	}
	for i := range ext.NodeUrls {
		if err := ext.NodeUrls[i].ValidateAcceptEncoding(); err != nil {
			return err
		}
	}
	return nil
}

// providerNameScope is the set within which a provider name has to be unique. A session manager is
// built per chain+api-interface and owns its own pairing map, keyed by the provider's name, so that
// is exactly the scope where two entries sharing a name collapse into one slot. The same name under
// a different chain lands in a different session manager and is harmless — rejecting it would break
// the common convention of labelling every upstream with its operator ("alchemy" on both ETH1 and
// POLYGON1).
type providerNameScope struct {
	chainID      string
	apiInterface string
}

// ValidateUniqueProviderNames rejects a configuration in which two providers on the same
// chain+api-interface share a name. Pass every list that feeds one router — static and backup
// together — because they are looked up against each other by address and a name shared across the
// two is as ambiguous as one shared within either.
//
// A provider's name IS its routing identity: it is what the session manager keys csm.pairing by and
// what the retry skip-list holds. Two providers sharing one collapse into a single entry, so one
// upstream serves every request while the other sits idle, and setting that name aside after a
// failure removes both and leaves nothing to retry against (MAG-2724).
//
// The router therefore refuses to start rather than serving at half capacity on a config it cannot
// route unambiguously. The message names every collision so one edit fixes the config.
func ValidateUniqueProviderNames(lists ...[]*RPCStaticProviderEndpoint) error {
	grouped := map[providerNameScope]map[string][]*RPCStaticProviderEndpoint{}
	for _, list := range lists {
		for _, ext := range list {
			if ext == nil {
				continue
			}
			scope := providerNameScope{chainID: ext.ChainID, apiInterface: ext.ApiInterface}
			if grouped[scope] == nil {
				grouped[scope] = map[string][]*RPCStaticProviderEndpoint{}
			}
			grouped[scope][ext.Name] = append(grouped[scope][ext.Name], ext)
		}
	}

	// Every collision is reported, sorted — an operator who duplicated three names should have to
	// fix the config once, not boot three times to discover them one at a time. Sorted because the
	// grouping is a map: reporting in range order would make the same bad config produce a
	// different message on each run.
	var collisions []string
	for scope, byName := range grouped {
		for name, entries := range byName {
			if len(entries) < 2 {
				continue
			}
			urls := make([]string, 0, len(entries))
			for _, entry := range entries {
				if len(entry.NodeUrls) > 0 {
					urls = append(urls, entry.NodeUrls[0].Url)
				}
			}
			collisions = append(collisions, fmt.Sprintf(
				"%q on chain %s api-interface %s is shared by %d providers (urls: %s)",
				name, scope.chainID, scope.apiInterface, len(entries), strings.Join(urls, ", "),
			))
		}
	}
	if len(collisions) == 0 {
		return nil
	}
	sort.Strings(collisions)
	return fmt.Errorf(
		"duplicate provider names: %s — a provider name is the router's identity for a node, so two nodes sharing one on the same chain and api-interface cannot be told apart; give each a distinct name",
		strings.Join(collisions, "; "),
	)
}

// GRPCConfigRefusal is a gRPC node url the router does not use, for its grpc-config (MAG-5134).
type GRPCConfigRefusal struct {
	ChainID  string
	Provider string
	// URL is the node url, redacted (utils.RedactURL).
	URL string
	// Reason says what is wrong with the url's grpc-config.
	Reason string

	endpoint *RPCStaticProviderEndpoint
	index    int
}

// GRPCConfigRefusals returns the gRPC node urls of lists the router refuses for their grpc-config
// (MAG-5134), across providers and tiers, in the order the lists give them:
//   - a url whose grpc-config is not valid on its own (common.GrpcConfig.Validate: an unknown
//     descriptor-source, file without a descriptor-set-path, a reflection-timeout out of bounds);
//   - a url whose descriptor resolution, as it behaves (common.GrpcConfig.EffectiveDescriptorConfig),
//     is not the chain's. The chain's is the one most of its valid gRPC urls declare, so the choice
//     does not depend on the order the config lists them in. When two or more are declared by
//     equally many urls, none is the chain's, and every valid gRPC url of the chain is refused: the
//     config has to say which one it means. The chain's method definitions are shared by all its
//     providers and its block parsing resolves through one registry, so urls that disagree parsed
//     against a different descriptor set from one run to the next.
//
// Only the url is refused: the router boots, and serves the chain from its other urls. A path a
// reflection url leaves behind is not read, the same file written two ways is one path, and hybrid
// without a path runs as reflection (GRPCConfigWarnings), so none of these is a disagreement.
func GRPCConfigRefusals(lists ...[]*RPCStaticProviderEndpoint) []GRPCConfigRefusal {
	type candidate struct {
		refusal   GRPCConfigRefusal
		effective common.GrpcDescriptorConfig
	}
	var refusals []GRPCConfigRefusal
	var candidates []candidate
	counts := map[string]map[common.GrpcDescriptorConfig]int{} // chain -> effective config -> urls
	for _, list := range lists {
		for _, ext := range list {
			if ext == nil || ext.ApiInterface != spectypes.APIInterfaceGrpc {
				continue
			}
			for i := range ext.NodeUrls {
				url := &ext.NodeUrls[i]
				refusal := GRPCConfigRefusal{ChainID: ext.ChainID, Provider: ext.Name, URL: utils.RedactURL(url.Url), endpoint: ext, index: i}
				if err := url.GrpcConfig.Validate(); err != nil {
					refusal.Reason = err.Error()
					refusals = append(refusals, refusal)
					continue
				}
				effective := url.GrpcConfig.EffectiveDescriptorConfig()
				if counts[ext.ChainID] == nil {
					counts[ext.ChainID] = map[common.GrpcDescriptorConfig]int{}
				}
				counts[ext.ChainID][effective]++
				candidates = append(candidates, candidate{refusal: refusal, effective: effective})
			}
		}
	}
	for _, c := range candidates {
		byConfig := counts[c.refusal.ChainID]
		if len(byConfig) < 2 {
			continue
		}
		chainConfig, tied := mostDeclared(byConfig)
		switch {
		case tied:
			c.refusal.Reason = fmt.Sprintf("the chain's gRPC node urls declare %s equally often, so none is the chain's: every gRPC node url of a chain must declare the same descriptor-source and descriptor-set-path", describeConfigs(byConfig))
		case c.effective != chainConfig:
			c.refusal.Reason = fmt.Sprintf("descriptor-source %s differs from the chain's, %s, which most of its gRPC node urls declare: every gRPC node url of a chain must declare the same descriptor-source and descriptor-set-path", c.effective, chainConfig)
		default:
			continue
		}
		refusals = append(refusals, c.refusal)
	}
	return inListOrder(lists, refusals)
}

// mostDeclared is the effective config the most urls declare, and whether another is declared as
// often.
func mostDeclared(byConfig map[common.GrpcDescriptorConfig]int) (chosen common.GrpcDescriptorConfig, tied bool) {
	best := -1
	for config, n := range byConfig {
		switch {
		case n > best:
			chosen, best, tied = config, n, false
		case n == best:
			tied = true
		}
	}
	return chosen, tied
}

// describeConfigs lists the configs a chain's urls declare, sorted, for a refusal's reason.
func describeConfigs(byConfig map[common.GrpcDescriptorConfig]int) string {
	described := make([]string, 0, len(byConfig))
	for config, n := range byConfig {
		described = append(described, fmt.Sprintf("%s (%d)", config, n))
	}
	sort.Strings(described)
	return strings.Join(described, ", ")
}

// inListOrder sorts refusals by where their url sits in lists.
func inListOrder(lists [][]*RPCStaticProviderEndpoint, refusals []GRPCConfigRefusal) []GRPCConfigRefusal {
	position := map[*RPCStaticProviderEndpoint]int{}
	for _, list := range lists {
		for _, ext := range list {
			if _, seen := position[ext]; !seen {
				position[ext] = len(position)
			}
		}
	}
	sort.SliceStable(refusals, func(i, j int) bool {
		if pi, pj := position[refusals[i].endpoint], position[refusals[j].endpoint]; pi != pj {
			return pi < pj
		}
		return refusals[i].index < refusals[j].index
	})
	return refusals
}

// GRPCConfigWarnings returns the gRPC node urls of lists the router runs other than their
// grpc-config reads: hybrid with no descriptor-set-path, which runs as reflection alone
// (common.GrpcConfig.HybridWithoutPath), as the router always ran it. Reason says so. They are
// warned of at boot, not refused.
func GRPCConfigWarnings(lists ...[]*RPCStaticProviderEndpoint) []GRPCConfigRefusal {
	var warnings []GRPCConfigRefusal
	for _, list := range lists {
		for _, ext := range list {
			if ext == nil || ext.ApiInterface != spectypes.APIInterfaceGrpc {
				continue
			}
			for i := range ext.NodeUrls {
				if ext.NodeUrls[i].GrpcConfig.HybridWithoutPath() {
					warnings = append(warnings, GRPCConfigRefusal{
						ChainID: ext.ChainID, Provider: ext.Name, URL: utils.RedactURL(ext.NodeUrls[i].Url),
						Reason:   "descriptor-source hybrid has no descriptor-set-path, so the url runs as reflection alone",
						endpoint: ext, index: i,
					})
				}
			}
		}
	}
	return warnings
}

// WithoutGRPCConfigRefusals returns list without the node urls refusals name: each provider that
// had one is a copy without it, and a provider left with no url is left out.
func WithoutGRPCConfigRefusals(list []*RPCStaticProviderEndpoint, refusals []GRPCConfigRefusal) []*RPCStaticProviderEndpoint {
	refused := map[*RPCStaticProviderEndpoint]map[int]bool{}
	for _, refusal := range refusals {
		if refused[refusal.endpoint] == nil {
			refused[refusal.endpoint] = map[int]bool{}
		}
		refused[refusal.endpoint][refusal.index] = true
	}
	kept := make([]*RPCStaticProviderEndpoint, 0, len(list))
	for _, ext := range list {
		indices, hasRefusal := refused[ext]
		if !hasRefusal {
			kept = append(kept, ext)
			continue
		}
		remaining := *ext
		remaining.NodeUrls = nil
		for i, url := range ext.NodeUrls {
			if !indices[i] {
				remaining.NodeUrls = append(remaining.NodeUrls, url)
			}
		}
		if len(remaining.NodeUrls) > 0 {
			kept = append(kept, &remaining)
		}
	}
	return kept
}

func (endpoint *RPCProviderEndpoint) UrlsString() string {
	st_urls := make([]string, len(endpoint.NodeUrls))
	for idx, url := range endpoint.NodeUrls {
		st_urls[idx] = url.UrlStr()
	}
	return strings.Join(st_urls, ", ")
}

func (endpoint *RPCProviderEndpoint) AddonsString() string {
	st_urls := make([]string, len(endpoint.NodeUrls))
	for idx, url := range endpoint.NodeUrls {
		st_urls[idx] = strings.Join(url.Addons, ",")
	}
	return strings.Join(st_urls, "; ")
}

func (endpoint *RPCProviderEndpoint) String() string {
	return endpoint.ChainID + ":" + endpoint.ApiInterface + " Network Address:" + endpoint.NetworkAddress.Address + " Node:" + endpoint.UrlsString() + " Addons:" + endpoint.AddonsString()
}

func (endpoint *RPCProviderEndpoint) Validate() error {
	if len(endpoint.NodeUrls) == 0 {
		return utils.FormatError("Empty URL list for endpoint", nil, utils.Attribute{Key: "endpoint", Value: endpoint.String()})
	}
	for _, url := range endpoint.NodeUrls {
		err := common.ValidateEndpoint(url.Url, endpoint.ApiInterface)
		if err != nil {
			return err
		}
	}
	return nil
}

func (rpcpe *RPCProviderEndpoint) Key() string {
	return rpcpe.ChainID + rpcpe.ApiInterface
}
