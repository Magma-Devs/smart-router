package common

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

func policyRow(id string, code int, errorName, class, reason string) *spectypes.ErrorRow {
	return &spectypes.ErrorRow{
		ID: id, Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC}, Code: json.RawMessage(fmt.Sprint(code)),
		Error: errorName, Class: class, Reason: reason, Source: "s",
	}
}

func usableSection(t *testing.T, catalog map[string]spectypes.Spec, index string) *spectypes.ErrorsSection {
	t.Helper()
	section := spectypes.ResolveErrors(catalog, index)
	require.True(t, section.Usable(), "%v", section.GraphErrors())
	return section
}

func jsonRPCRecord(code int, text string) ErrorRecord {
	return ErrorRecord{Interface: spectypes.APIInterfaceJsonRPC, Status: 200, Code: json.Number(fmt.Sprint(code)), Text: text}
}

// PRD §8.3: a chain's own verdict loads with its class's flags, and the relay path reads them from
// the verdict the policy gives (PRD §2.3).
func TestChainErrorPolicy_AChainsOwnVerdictLoadsWithItsClassFlags(t *testing.T) {
	section := &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{
		policyRow("solana.own_c2", -40001, "CHAIN_SOLANA_OWN_INVALID", spectypes.ErrorClassC2, ""),
		policyRow("solana.own_c3", -40002, "CHAIN_SOLANA_OWN_BEHIND", spectypes.ErrorClassC3, spectypes.ErrorReasonBehind),
		policyRow("solana.own_c3_off", -40003, "CHAIN_SOLANA_OWN_OFF", spectypes.ErrorClassC3, spectypes.ErrorReasonMethodOff),
		policyRow("solana.own_c4", -40004, "NODE_SOLANA_OWN_QUOTA", spectypes.ErrorClassC4, ""),
		policyRow("solana.own_c5", -40005, "NODE_SOLANA_OWN_BROKEN", spectypes.ErrorClassC5, ""),
	}}
	policy := NewChainErrorPolicy("SOLANA", section, false)
	require.NotNil(t, policy)
	require.Len(t, policy.OwnVerdicts(), 5)

	verdictFor := func(code int) *RouterError {
		verdict := policy.Classify(FamilyScope(ChainFamilySolana), jsonRPCRecord(code, "own"), ReplyContext{Method: "getSlot"})
		require.Equal(t, StageSpecRow, verdict.Stage)
		require.NotNil(t, verdict.RouterError)
		return verdict.RouterError
	}
	invalid := verdictFor(-40001)
	assert.False(t, invalid.Retryable)
	assert.False(t, invalid.EndpointAtFault())
	assert.Equal(t, "CHAIN_SOLANA_OWN_INVALID", invalid.Name)
	assert.Equal(t, CategoryExternal, invalid.Category)

	behind := verdictFor(-40002)
	assert.True(t, behind.Retryable)
	assert.True(t, behind.SubCategory.IsDataScope())
	assert.False(t, behind.EndpointAtFault())

	off := verdictFor(-40003)
	assert.True(t, off.SubCategory.IsNodeCapability(), "limit, version and method_off are the capability axis")

	quota := verdictFor(-40004)
	assert.True(t, quota.IsRateLimited())

	broken := verdictFor(-40005)
	assert.True(t, broken.Retryable)
	assert.True(t, broken.EndpointAtFault())

	for _, own := range policy.OwnVerdicts() {
		class, ok := ClassOfFlags(own)
		require.True(t, ok, own.Name)
		assert.Equal(t, own.Class, class, "%s: its flags give the class its row named", own.Name)
	}
}

// PRD §8.3: two of a chain's own verdicts are distinct under errors.Is, and neither is UNKNOWN_ERROR,
// though none has a code; wrapped or not.
func TestChainErrorPolicy_OwnVerdictsAreDistinctUnderErrorsIs(t *testing.T) {
	policy := NewChainErrorPolicy("SOLANA", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{
		policyRow("solana.one", -40001, "CHAIN_SOLANA_ONE", spectypes.ErrorClassC2, ""),
		policyRow("solana.two", -40002, "CHAIN_SOLANA_TWO", spectypes.ErrorClassC2, ""),
	}}, false)
	one, two := policy.OwnVerdicts()["CHAIN_SOLANA_ONE"], policy.OwnVerdicts()["CHAIN_SOLANA_TWO"]
	require.NotNil(t, one)
	require.NotNil(t, two)
	assert.True(t, one.ChainOwn())
	assert.Zero(t, one.Code, "a chain's own verdict has no number")

	assert.True(t, errors.Is(one, one))
	assert.False(t, errors.Is(one, two))
	assert.False(t, errors.Is(one, RouterErrorUnknown))
	assert.False(t, errors.Is(RouterErrorUnknown, one))
	wrapped := NewRouterError(one, "relay failed")
	assert.True(t, errors.Is(wrapped, one))
	assert.False(t, errors.Is(wrapped, two))
	assert.False(t, errors.Is(wrapped, RouterErrorUnknown))
	assert.False(t, errors.Is(fmt.Errorf("relay failed: %w", two), one))

	// Another chain defining the same name has its own verdict: one name may carry another class
	// per chain (PRD §9).
	other := NewChainErrorPolicy("SOLANAT", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{
		policyRow("solana.one", -40001, "CHAIN_SOLANA_ONE", spectypes.ErrorClassC5, ""),
	}}, false)
	assert.False(t, errors.Is(other.OwnVerdicts()["CHAIN_SOLANA_ONE"], one))
	assert.True(t, other.OwnVerdicts()["CHAIN_SOLANA_ONE"].Retryable)
	assert.False(t, one.Retryable)
}

// PRD §8.3: a row naming a router-owned verdict resolves to the router's own *RouterError, the
// pointer its logic compares (IsBlockNotAvailableError, rywReplyIsAlreadyKnown, …); none of the
// chain's own verdicts goes into the registry.
func TestChainErrorPolicy_ARowNamingARouterVerdictResolvesToTheRoutersOwn(t *testing.T) {
	section := &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{
		policyRow("solana.block_cleaned_up", -32001, "CHAIN_STATE_PRUNED", "", ""),
		policyRow("solana.block_missing", -32004, "CHAIN_BLOCK_NOT_FOUND", "", ""),
		policyRow("solana.own", -40001, "CHAIN_SOLANA_NEW_ONE", spectypes.ErrorClassC2, ""),
	}}
	policy := NewChainErrorPolicy("SOLANA", section, false)
	verdict := policy.Classify(FamilyScope(ChainFamilySolana), jsonRPCRecord(-32004, "Block not available for slot 5"), ReplyContext{})
	require.Equal(t, StageSpecRow, verdict.Stage)
	assert.Same(t, RouterErrorChainBlockNotFound, verdict.RouterError)
	assert.Same(t, RouterErrorChainStatePruned, policy.VerdictOf(section.Rows[0]))
	assert.Len(t, policy.OwnVerdicts(), 1)
	_, registered := RouterErrorByName("CHAIN_SOLANA_NEW_ONE")
	assert.False(t, registered, "a chain's own verdict never enters the registry")
}

// PRD §8.3: a row a child replaces applies only to the child and keeps the parent row's place (ETH1
// C5 vs BASE C2): the same reply is the node's fault on ETH1 and the caller's on BASE.
func TestChainErrorPolicy_AReplacedRowAppliesOnlyToTheChild(t *testing.T) {
	catalog := map[string]spectypes.Spec{
		"ETH1": familyCheckSpec("ETH1", nil, []*spectypes.ErrorRow{
			policyRow("evm.first", -40010, "CHAIN_EVM_FIRST", spectypes.ErrorClassC2, ""),
			policyRow("evm.lagging", -40011, "CHAIN_EVM_LAGGING", spectypes.ErrorClassC5, ""),
		}),
		"BASE": familyCheckSpec("BASE", []string{"ETH1"}, []*spectypes.ErrorRow{
			policyRow("evm.lagging", -40011, "CHAIN_EVM_LAGGING", spectypes.ErrorClassC2, ""),
		}),
	}
	eth1 := NewChainErrorPolicy("ETH1", usableSection(t, catalog, "ETH1"), false)
	base := NewChainErrorPolicy("BASE", usableSection(t, catalog, "BASE"), false)
	assert.Equal(t, []string{"evm.first", "evm.lagging"}, []string{base.Section().Rows[0].ID, base.Section().Rows[1].ID}, "the replacement keeps ETH1's place")

	record := jsonRPCRecord(-40011, "lagging")
	onETH1 := eth1.Classify(FamilyScope(ChainFamilyEVM), record, ReplyContext{}).RouterError
	onBASE := base.Classify(FamilyScope(ChainFamilyEVM), record, ReplyContext{}).RouterError
	assert.True(t, onETH1.EndpointAtFault())
	assert.True(t, onETH1.Retryable)
	assert.False(t, onBASE.Retryable)
	assert.False(t, onBASE.EndpointAtFault())
}

// A chain whose section can't be a policy, the refused one included, and one with nothing to act on
// run on the router's own rules: no policy.
func TestChainErrorPolicy_NoPolicyWithoutAUsableSection(t *testing.T) {
	assert.Nil(t, NewChainErrorPolicy("X", nil, true))
	assert.Nil(t, NewChainErrorPolicy("X", spectypes.RefusedErrorsSection(), true))
	assert.Nil(t, NewChainErrorPolicy("X", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion}, true), "no rows and no shapes: nothing to read")
	inherit := false
	catalog := map[string]spectypes.Spec{
		"LEFT":   familyCheckSpec("LEFT", nil, []*spectypes.ErrorRow{policyRow("x.shared", 1, "CHAIN_X_ONE", spectypes.ErrorClassC2, "")}),
		"RIGHT":  familyCheckSpec("RIGHT", nil, []*spectypes.ErrorRow{policyRow("x.shared", 2, "CHAIN_X_TWO", spectypes.ErrorClassC2, "")}),
		"BOTH":   familyCheckSpec("BOTH", []string{"LEFT", "RIGHT"}, nil),
		"OPTOUT": familyCheckSpec("OPTOUT", []string{"LEFT"}, []*spectypes.ErrorRow{}),
	}
	catalog["OPTOUT"].Errors.Inherit = &inherit
	assert.Nil(t, NewChainErrorPolicy("BOTH", spectypes.ResolveErrors(catalog, "BOTH"), true), "a graph error refuses the policy")
	assert.Nil(t, NewChainErrorPolicy("OPTOUT", spectypes.ResolveErrors(catalog, "OPTOUT"), true), "CANTO's case: no rows on purpose, and no shapes to read")

	policy := NewChainErrorPolicy("LEFT", spectypes.ResolveErrors(catalog, "LEFT"), true)
	require.NotNil(t, policy)
	assert.True(t, policy.Bundled())
	assert.False(t, NewChainErrorPolicy("LEFT", spectypes.ResolveErrors(catalog, "LEFT"), false).Bundled())
}

// The router's endpoints register their chain's policy as they boot, and every reader takes it
// without a lock.
func TestRegisterChainErrorPolicy(t *testing.T) {
	t.Cleanup(func() { RegisterChainErrorPolicy("REGISTRYTEST", nil); RegisterChainErrorPolicy("REGISTRYOTHER", nil) })
	policy := NewChainErrorPolicy("REGISTRYTEST", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{
		policyRow("x.a", 1, "CHAIN_STATE_PRUNED", "", ""),
	}}, false)
	assert.Nil(t, ChainErrorPolicyOf("REGISTRYTEST"))
	RegisterChainErrorPolicy("REGISTRYTEST", policy)
	RegisterChainErrorPolicy("REGISTRYOTHER", policy)
	assert.Same(t, policy, ChainErrorPolicyOf("REGISTRYTEST"))
	RegisterChainErrorPolicy("REGISTRYTEST", nil)
	assert.Nil(t, ChainErrorPolicyOf("REGISTRYTEST"), "a chain refused at boot runs on the router's own rules")
	assert.Same(t, policy, ChainErrorPolicyOf("REGISTRYOTHER"))
	assert.Nil(t, ChainErrorPolicyOf("REGISTRYTEST").Section())
}
