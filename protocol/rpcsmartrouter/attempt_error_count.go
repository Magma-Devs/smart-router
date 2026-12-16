package rpcsmartrouter

import (
	"context"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
)

// attemptErrorCount holds a failed attempt's count in smartrouter_errors_total until the attempt's
// goroutine has the error the attempt ends with. relayInnerDirect marks the attempt as one that
// counts, and the goroutine emits it once under relaycore.ClassifyAttemptError, the verdict
// relay_end gives the attempt, unless the relay processor is handed the attempt as the node's
// answer instead (a not-found inside an upstream's 5xx), which the results manager counts as a
// node error.
type attemptErrorCount struct {
	counts bool
	origin common.ErrorOrigin
}

type attemptErrorCountKey struct{}

// withAttemptErrorCount gives one attempt its attemptErrorCount.
func withAttemptErrorCount(ctx context.Context) (context.Context, *attemptErrorCount) {
	count := &attemptErrorCount{}
	return context.WithValue(ctx, attemptErrorCountKey{}, count), count
}

// countAttemptError marks the attempt ctx belongs to as a failure smartrouter_errors_total counts.
// An attempt with no attemptErrorCount is counted by nobody.
func countAttemptError(ctx context.Context, origin common.ErrorOrigin) {
	if count, _ := ctx.Value(attemptErrorCountKey{}).(*attemptErrorCount); count != nil {
		count.counts, count.origin = true, origin
	}
}

// emit counts a marked attempt that ended with err, under the attempt's verdict.
func (count *attemptErrorCount) emit(err error, chainID string, protocolMessage chainlib.ProtocolMessage) {
	if count == nil || !count.counts || err == nil {
		return
	}
	common.EmitErrorMetric(relaycore.ClassifyAttemptError(err, chainID, protocolMessage), chainID, count.origin)
}
