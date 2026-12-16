// Package relaycoretest provides test utilities for relay processor tests.
// This package should only be imported by test files.
package relaycoretest

import (
	"time"

	"github.com/goccy/go-json"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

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

// RelayProcessorMetrics is a mock metrics implementation for tests
var RelayProcessorMetrics = &RelayProcessorMetricsMock{}

// SendSuccessRespJsonRpc sends a successful JSON-RPC response to the relay processor
func SendSuccessRespJsonRpc(relayProcessor *relaycore.RelayProcessor, provider string, delay time.Duration) {
	time.Sleep(delay)
	id, _ := json.Marshal(1)
	resultBody, _ := json.Marshal(map[string]string{"result": "success"})
	res := rpcclient.JsonrpcMessage{
		Version: "2.0",
		ID:      id,
		Result:  resultBody,
	}
	resBytes, _ := json.Marshal(res)
	relayProcessor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
	response := &relaycore.RelayResponse{
		RelayResult: common.RelayResult{
			Request: &pairingtypes.RelayRequest{
				RelaySession: &pairingtypes.RelaySession{},
				RelayData:    &pairingtypes.RelayPrivateData{},
			},
			Reply:        &pairingtypes.RelayReply{Data: resBytes, LatestBlock: 1},
			ProviderInfo: common.ProviderInfo{ProviderAddress: provider},
			StatusCode:   200,
		},
		Err: nil,
	}
	relayProcessor.SetResponse(response)
}

// SendSuccessResp sends a successful response to the relay processor
func SendSuccessResp(relayProcessor *relaycore.RelayProcessor, provider string, delay time.Duration) {
	time.Sleep(delay)
	relayProcessor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
	response := &relaycore.RelayResponse{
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

// SendProtocolError sends a protocol error response to the relay processor
func SendProtocolError(relayProcessor *relaycore.RelayProcessor, provider string, delay time.Duration, err error) {
	time.Sleep(delay)
	relayProcessor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), err)
	response := &relaycore.RelayResponse{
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

// SendNodeError sends a node error response to the relay processor
func SendNodeError(relayProcessor *relaycore.RelayProcessor, provider string, delay time.Duration) {
	time.Sleep(delay)
	relayProcessor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
	response := &relaycore.RelayResponse{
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

// SendNodeErrorJsonRpc sends a JSON-RPC node error response to the relay processor
func SendNodeErrorJsonRpc(relayProcessor *relaycore.RelayProcessor, provider string, delay time.Duration) {
	time.Sleep(delay)
	id, _ := json.Marshal(1)
	res := rpcclient.JsonrpcMessage{
		Version: "2.0",
		ID:      id,
		Error:   &rpcclient.JsonError{Code: 1, Message: "test"},
	}
	resBytes, _ := json.Marshal(res)

	relayProcessor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
	response := &relaycore.RelayResponse{
		RelayResult: common.RelayResult{
			Request: &pairingtypes.RelayRequest{
				RelaySession: &pairingtypes.RelaySession{},
				RelayData:    &pairingtypes.RelayPrivateData{},
			},
			Reply:        &pairingtypes.RelayReply{Data: resBytes},
			ProviderInfo: common.ProviderInfo{ProviderAddress: provider},
			StatusCode:   500,
		},
		Err: nil,
	}
	relayProcessor.SetResponse(response)
}
