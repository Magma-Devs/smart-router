package common

import (
	"sort"
	"strings"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The router's lists the spec validator reads (PRD §4: "rules are read from the router's registry,
// vocabulary and tables, never a copied list"; MAG-5604). Each comes from where the router keeps
// it, so a verdict, family or route row added to the router reaches lava-specs CI and the boot check
// with no second edit.

// ChainFamilies is every chain family the registry names, in declaration order: a chain's own
// verdict is CHAIN_<TOKEN>_* or NODE_<TOKEN>_*, TOKEN being one of these families' ChainFamilyToken
// (PRD §2.2).
func ChainFamilies() []ChainFamily {
	var families []ChainFamily
	for family := ChainFamilyEVM; !strings.HasPrefix(family.String(), "ChainFamily("); family++ {
		families = append(families, family)
	}
	return families
}

// chainFamilyTokens are the families whose verdict names don't carry their name upper-cased: PRD
// §2.7 names a Cosmos SDK chain's own verdict CHAIN_COSMOS_*, and the registry names Polygon zkEVM's
// CHAIN_ZKEVM_*.
var chainFamilyTokens = map[ChainFamily]string{
	ChainFamilyCosmosSDK:    "COSMOS",
	ChainFamilyPolygonZkEVM: "ZKEVM",
}

// ChainFamilyToken is the token a family's own verdict names carry, CHAIN_<TOKEN>_* or
// NODE_<TOKEN>_*: the family's name upper-cased ("SOLANA", "STARKNET"), except where
// chainFamilyTokens says otherwise.
func ChainFamilyToken(family ChainFamily) string {
	if token, ok := chainFamilyTokens[family]; ok {
		return token
	}
	return strings.ToUpper(family.String())
}

// RegisteredRouterErrors is every verdict the registry holds, UNKNOWN_ERROR included, by code.
func RegisteredRouterErrors() []*RouterError {
	routerErrors := make([]*RouterError, 0, len(errorRegistry))
	for _, routerError := range errorRegistry {
		routerErrors = append(routerErrors, routerError)
	}
	sort.Slice(routerErrors, func(i, j int) bool { return routerErrors[i].Code < routerErrors[j].Code })
	return routerErrors
}

// StatusDecidedHTTPStatuses are the HTTP statuses the status alone decides, whatever the body
// (rulebook Part I §1; PRD §3.2 step 3): 401, 402 and 403 are C6, 429 is C4. A spec row may not
// match them (PRD §4.3). The classifier's step 3 decides 429 on every interface (ClassifyPrefix), and
// 401, 402 and 403 on a REST read (MAG-5254 item 3); JSON-RPC's three are MAG-5248 item 1.
var StatusDecidedHTTPStatuses = []int{401, 402, 403, httpTooManyRequests}

// StatusDecidedGRPCStatuses are the gRPC statuses the status alone decides (C6; PRD §3.2 step 3,
// MAG-5132). RESOURCE_EXHAUSTED is decided too, by its own rule: only a C2 over_limit or a C4 row
// may name it (PRD §4.3).
var StatusDecidedGRPCStatuses = []string{"PERMISSION_DENIED", "UNAUTHENTICATED"}

// StatusDecidedVerdicts are the verdicts a status the status decides gives as C6, which no spec row
// may name (PRD §4.2): the status decides them.
var StatusDecidedVerdicts = []*RouterError{RouterErrorNodeUnauthorized, RouterErrorNodeAccessDenied}

// RouteRefusalPhrases are the phrases the router's REST rows read as a node refusing the route
// (genericErrorMappings), lower-cased. A spec row on rest or graphql may not match them until
// MAG-5840 removes those rows (PRD §4.3). MAG-5253 moved the seven node-software REST rows and kept
// these.
func RouteRefusalPhrases() []string {
	var phrases []string
	for _, mapping := range genericErrorMappings[TransportREST] {
		if mapping.RouterError != RouterErrorNodeEndpointNotFound && mapping.RouterError != RouterErrorNodeMethodNotAllowed {
			continue
		}
		if contains, ok := mapping.Matcher.(messageContainsMatcher); ok {
			phrases = append(phrases, contains.substring)
		}
	}
	return phrases
}

// BundledGRPCMethods are the gRPC methods whose definitions the router bundles, by full
// service/method name: a gRPC shape may only name these (PRD §4.1), since only a reply the router can
// decode with a bundled definition has fields a shape's pointers can read (MAG-5128). The router
// bundles none yet, so no gRPC shape passes: MAG-5128 fills this from its bundled descriptors.
func BundledGRPCMethods() map[string]bool {
	return map[string]bool{}
}

// ChainFamilyOfCatalog is the family a chain gets from the specs in catalog, as RegisterChainFamilies
// gives it (the family of its first import that has one, #734); ChainFamilyUnknown when none does.
func ChainFamilyOfCatalog(catalog map[string]spectypes.Spec, index string) ChainFamily {
	if family, ok := resolveChainFamily(index, catalog, map[string]bool{}); ok {
		return family
	}
	return ChainFamilyUnknown
}
