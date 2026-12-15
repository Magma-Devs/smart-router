package relaycore

import (
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// Testing helpers for relay processor tests
// This file is only compiled during tests (_test.go suffix)
//
// relaycore's own tests cannot import relaycoretest, which imports relaycore: Go refuses that
// import cycle for a package's internal tests. So the declarations here that relaycoretest's
// testing_helpers.go also has are copies of it, and
// TestRelaycoreTestHelpers_TheInPackageCopiesMatchRelaycoretest fails when one drifts. The copies
// stay because every test here that uses them also reads relaycore's unexported state or an
// in-package test helper: most build their processor on mockRelayStateMachine
// (relay_processor_test.go), which relaycoretest does not have.

// RelayProcessorMetricsMock is a mock implementation of metrics interfaces for testing. It records
// nothing; GetChainIdAndApiInterface answers ChainID and APIInterface, or "testId" and
// "testInterface" while they are empty.
type RelayProcessorMetricsMock struct {
	ChainID      string
	APIInterface string
}

func (romm *RelayProcessorMetricsMock) SetRelayNodeErrorMetric(chainId, apiInterface, providerAddress, method string) {
}

func (romm *RelayProcessorMetricsMock) SetRelayNodeResultMetric(chainId, apiInterface, providerAddress, method string) {
}

func (romm *RelayProcessorMetricsMock) SetProviderRefusalMetric(chainId, apiInterface, providerAddress string, status int) {
}

func (romm *RelayProcessorMetricsMock) RecordHedgeRelaySent(chainId string, apiInterface string, method string) {
}

func (romm *RelayProcessorMetricsMock) GetChainIdAndApiInterface() (string, string) {
	if romm.ChainID == "" && romm.APIInterface == "" {
		return "testId", "testInterface"
	}
	return romm.ChainID, romm.APIInterface
}

var RelayProcessorMetrics = &RelayProcessorMetricsMock{}

func SendSuccessResp(relayProcessor *RelayProcessor, provider string, delay time.Duration) {
	time.Sleep(delay)
	relayProcessor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
	response := &RelayResponse{
		RelayResult: common.RelayResult{
			Request: &pairingtypes.RelayRequest{
				RelaySession: &pairingtypes.RelaySession{},
				RelayData:    &pairingtypes.RelayPrivateData{},
			},
			Reply:        &pairingtypes.RelayReply{Data: []byte("ok"), LatestBlock: 1},
			ProviderInfo: common.ProviderInfo{ProviderAddress: provider},
			StatusCode:   200,
		},
		Err: nil,
	}
	relayProcessor.SetResponse(response)
}

func SendProtocolError(relayProcessor *RelayProcessor, provider string, delay time.Duration, err error) {
	time.Sleep(delay)
	relayProcessor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), err)
	response := &RelayResponse{
		RelayResult: common.RelayResult{
			Request: &pairingtypes.RelayRequest{
				RelaySession: &pairingtypes.RelaySession{},
				RelayData:    &pairingtypes.RelayPrivateData{},
			},
			Reply:        &pairingtypes.RelayReply{Data: []byte(`{"message":"bad","code":123}`)},
			ProviderInfo: common.ProviderInfo{ProviderAddress: provider},
			StatusCode:   0,
		},
		Err: err,
	}
	relayProcessor.SetResponse(response)
}

func SendNodeError(relayProcessor *RelayProcessor, provider string, delay time.Duration) {
	time.Sleep(delay)
	relayProcessor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
	response := &RelayResponse{
		RelayResult: common.RelayResult{
			Request: &pairingtypes.RelayRequest{
				RelaySession: &pairingtypes.RelaySession{},
				RelayData:    &pairingtypes.RelayPrivateData{},
			},
			Reply:        &pairingtypes.RelayReply{Data: []byte(`{"message":"bad","code":123}`)},
			ProviderInfo: common.ProviderInfo{ProviderAddress: provider},
			StatusCode:   500,
		},
		Err: nil,
	}
	relayProcessor.SetResponse(response)
}

// SendNodeErrorWithRetryable sends a node error and lets the caller set the
// IsNonRetryable flag that the classifier would normally populate. Used to
// exercise the retry gate via GetResultsSummary().HasNonRetryableNodeError.
func SendNodeErrorWithRetryable(relayProcessor *RelayProcessor, provider string, delay time.Duration, nonRetryable bool) {
	time.Sleep(delay)
	relayProcessor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
	response := &RelayResponse{
		RelayResult: common.RelayResult{
			Request: &pairingtypes.RelayRequest{
				RelaySession: &pairingtypes.RelaySession{},
				RelayData:    &pairingtypes.RelayPrivateData{},
			},
			Reply:          &pairingtypes.RelayReply{Data: []byte(`{"message":"bad","code":123}`)},
			ProviderInfo:   common.ProviderInfo{ProviderAddress: provider},
			StatusCode:     500,
			IsNodeError:    true,
			IsNonRetryable: nonRetryable,
		},
		Err: nil,
	}
	relayProcessor.SetResponse(response)
}
