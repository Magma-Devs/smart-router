package routersession

import (
	"fmt"
	"sort"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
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
	// KeyOwner says who can act when this provider refuses the router (HTTP 401, 402 or 403): magma,
	// customer or unknown, the default when it is left out (rulebook Part I R-I, Metric; MAG-6269).
	// It rides on the access_refused event and the refusal episode gauge, so whoever reads the alert
	// knows whose key it is. It changes nothing in routing.
	KeyOwner string `yaml:"key-owner,omitempty" json:"key-owner,omitempty" mapstructure:"key-owner,omitempty"`
}

// The values key-owner takes (rulebook Part I R-I, Metric: "magma|customer|unknown, default
// unknown").
const (
	KeyOwnerMagma    = "magma"
	KeyOwnerCustomer = "customer"
	KeyOwnerUnknown  = "unknown"
)

// EffectiveKeyOwner is the provider's key-owner, unknown when it is left out.
func (ext *RPCStaticProviderEndpoint) EffectiveKeyOwner() string {
	if ext.KeyOwner == "" {
		return KeyOwnerUnknown
	}
	return ext.KeyOwner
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
			return fmt.Errorf("provider %s, node url %d: %w", ext.Name, i+1, err)
		}
	}
	switch ext.KeyOwner {
	case "", KeyOwnerMagma, KeyOwnerCustomer, KeyOwnerUnknown:
	default:
		return fmt.Errorf("provider %s: key-owner %q is not one of %s, %s or %s", ext.Name, ext.KeyOwner, KeyOwnerMagma, KeyOwnerCustomer, KeyOwnerUnknown)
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

// GRPCConfigRefusal is a gRPC node url the router does not use as it is configured, or runs other
// than its config reads (MAG-5134).
type GRPCConfigRefusal struct {
	ChainID  string
	Provider string
	// URL is the node url, redacted (utils.RedactURL).
	URL string
	// Endpoint names the node url as a log line names a node: its provider's name and its
	// fingerprint (metrics.NodeLogName).
	Endpoint string
	// Reason says what is wrong with the url or its grpc-config, or how the router runs the url.
	Reason string

	endpoint *RPCStaticProviderEndpoint
	index    int
}

// GRPCConfigRefusals returns the gRPC node urls of static and backup the router refuses for their
// config (MAG-5134), static first, each list in its order:
//   - a url the router does not relay to as written (GRPCNodeURLError: no grpc or grpcs scheme, or
//     plaintext the config does not allow, MAG-6219);
//   - a url whose grpc-config is not valid on its own (common.GrpcConfig.Validate: an unknown
//     descriptor-source, file without a descriptor-set-path, a reflection-timeout out of bounds).
//
// Its connection rejects either before it dials, on every relay, as it always did (initialize), so
// such a url answers no relay.
//
// A url is never refused for resolving definitions differently from the chain's other urls: it
// shares definitions only with the urls that resolve them as it does (ChainDescriptorGroups), so a
// chain may mix descriptor sources, as it always could.
//
// The router always booted with such a url, and refusing it must not stop a router that started: a
// chain every static gRPC url of which is invalid keeps them (GRPCConfigWarnings says so), since
// refusing them would leave its listener nothing to serve with. Only the url is refused otherwise,
// and the chain is served from its other urls.
func GRPCConfigRefusals(static, backup []*RPCStaticProviderEndpoint) []GRPCConfigRefusal {
	refusals, _ := grpcConfigVerdicts(static, backup)
	return refusals
}

// GRPCConfigWarnings returns the gRPC node urls of static and backup the router runs other than
// their grpc-config reads, static first, each list in its order, with Reason saying how:
//   - hybrid with no descriptor-set-path, which runs as reflection alone
//     (common.GrpcConfig.HybridWithoutPath), as the router always ran it;
//   - an invalid url or grpc-config kept because every static gRPC url of its chain is invalid
//     (GRPCConfigRefusals): it is kept, and fails every request before dialing, as it always did.
//
// They are warned of at boot, not refused.
func GRPCConfigWarnings(static, backup []*RPCStaticProviderEndpoint) []GRPCConfigRefusal {
	_, warnings := grpcConfigVerdicts(static, backup)
	return warnings
}

// grpcConfigVerdicts is GRPCConfigRefusals and GRPCConfigWarnings together.
func grpcConfigVerdicts(static, backup []*RPCStaticProviderEndpoint) (refusals, warnings []GRPCConfigRefusal) {
	type invalidURL struct {
		verdict GRPCConfigRefusal
		static  bool
	}
	var invalid []invalidURL
	validStatic := map[string]bool{} // chain -> it has a valid static gRPC url
	for _, tier := range []struct {
		list   []*RPCStaticProviderEndpoint
		static bool
	}{{static, true}, {backup, false}} {
		for _, ext := range tier.list {
			if ext == nil || ext.ApiInterface != spectypes.APIInterfaceGrpc {
				continue
			}
			for i := range ext.NodeUrls {
				url := &ext.NodeUrls[i]
				verdict := GRPCConfigRefusal{ChainID: ext.ChainID, Provider: ext.Name, URL: utils.RedactURL(url.Url), Endpoint: metrics.NodeLogName(ext.Name, url.Url), endpoint: ext, index: i}
				err := GRPCNodeURLError(url)
				if err != nil {
					err = metrics.NodeError(err, ext.Name, url.Url)
				} else {
					err = url.GrpcConfig.Validate()
				}
				if err != nil {
					verdict.Reason = err.Error()
					invalid = append(invalid, invalidURL{verdict: verdict, static: tier.static})
					continue
				}
				if tier.static {
					validStatic[ext.ChainID] = true
				}
				if url.GrpcConfig.HybridWithoutPath() {
					verdict.Reason = "descriptor-source hybrid has no descriptor-set-path, so the url runs as reflection alone"
					warnings = append(warnings, verdict)
				}
			}
		}
	}
	for _, url := range invalid {
		if url.static && !validStatic[url.verdict.ChainID] {
			url.verdict.Reason = "every static gRPC node url of the chain has an invalid url or grpc-config, so the url is kept, and fails every request before dialing, as before: " + url.verdict.Reason
			warnings = append(warnings, url.verdict)
			continue
		}
		refusals = append(refusals, url.verdict)
	}
	lists := [][]*RPCStaticProviderEndpoint{static, backup}
	return inListOrder(lists, refusals), inListOrder(lists, warnings)
}

// inListOrder sorts verdicts by where their url sits in lists.
func inListOrder(lists [][]*RPCStaticProviderEndpoint, verdicts []GRPCConfigRefusal) []GRPCConfigRefusal {
	position := map[*RPCStaticProviderEndpoint]int{}
	for _, list := range lists {
		for _, ext := range list {
			if _, seen := position[ext]; !seen {
				position[ext] = len(position)
			}
		}
	}
	sort.SliceStable(verdicts, func(i, j int) bool {
		if pi, pj := position[verdicts[i].endpoint], position[verdicts[j].endpoint]; pi != pj {
			return pi < pj
		}
		return verdicts[i].index < verdicts[j].index
	})
	return verdicts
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
