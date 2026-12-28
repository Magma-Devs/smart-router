package chainlib

import (
	"encoding/json"
	"errors"
	"strings"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// nullRoundCode is the JSON-RPC error code a Lotus node answers with when it is asked for the block of
// a null round, a Filecoin epoch in which no block was made (Lotus api.ENullRound).
const nullRoundCode = 12

// nullRoundFailure marks the error of a check whose node answered that the height it asked for is a
// null round. That is an answer about the chain and not about the node, which may well hold the
// history the check looks for (MAG-6400).
type nullRoundFailure struct{ err error }

func (e *nullRoundFailure) Error() string { return e.err.Error() }

func (e *nullRoundFailure) Unwrap() error { return e.err }

// atNullRound is err marked as a null round's when nullRound is set; err as it is when it is not set or
// err is nil.
func atNullRound(nullRound bool, err error) error {
	if !nullRound || err == nil {
		return err
	}
	return &nullRoundFailure{err: err}
}

// isNullRoundReply reports whether a reply says the height it was asked for is a null round:
//
//	{"jsonrpc":"2.0","id":1,"error":{"code":12,"message":"requested epoch was a null round (3333698)","data":3333698}}
//
// The reply decides alone, by its code and its words together. The router has no Filecoin family (FVM
// is read as EVM), and another node may use code 12 for something else.
func isNullRoundReply(data []byte) bool {
	var reply struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	return json.Unmarshal(data, &reply) == nil && reply.Error != nil &&
		reply.Error.Code == nullRoundCode && strings.Contains(strings.ToLower(reply.Error.Message), "null round")
}

// headPastNullRound is the head a check's next attempt measures from, after an attempt from latestBlock
// failed with err. When that attempt asked for the block a fixed distance behind the head and met a
// null round, it is one lower, so the next attempt asks for the epoch before: asked again, the node
// would answer the same. A node that serves the deeper epoch holds the history the distance asks for.
// The step never goes the other way, where a node that pruned the distance would pass.
//
// The check's own attempts bound the steps (verifyWithRetries), so a null round costs no more requests
// than any other failure. Filecoin makes five blocks an epoch on average, so an epoch has none with
// probability e^-5 (0.7%; 2 of 110 epochs read on its test network were null), and every attempt
// meeting one is not worth more.
func headPastNullRound(err error, verification VerificationContainer, latestBlock uint64) uint64 {
	var nullRound *nullRoundFailure
	if !errors.As(err, &nullRound) ||
		verification.ParseDirective.FunctionTag != spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM ||
		verification.LatestDistance == 0 || latestBlock <= verification.LatestDistance {
		return latestBlock
	}
	return latestBlock - 1
}
