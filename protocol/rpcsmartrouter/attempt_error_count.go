package rpcsmartrouter

import (
	"context"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// attemptErrorCount holds a failed attempt's count in smartrouter_errors_total until the attempt's
// goroutine knows what the attempt became. relayInnerDirect files the verdict, and the goroutine
// emits it once, unless the relay processor is handed the attempt as the node's answer instead
// (a not-found inside an upstream's 5xx), which the results manager counts as a node error.
type attemptErrorCount struct {
	routerError *common.RouterError
	chainID     string
	origin      common.ErrorOrigin
}

type attemptErrorCountKey struct{}

// withAttemptErrorCount gives one attempt its attemptErrorCount.
func withAttemptErrorCount(ctx context.Context) (context.Context, *attemptErrorCount) {
	count := &attemptErrorCount{}
	return context.WithValue(ctx, attemptErrorCountKey{}, count), count
}

// countAttemptError files the verdict of the attempt ctx belongs to. An attempt with no
// attemptErrorCount, one relayInnerDirect is called for directly, is counted at once.
func countAttemptError(ctx context.Context, routerError *common.RouterError, chainID string, origin common.ErrorOrigin) {
	if routerError == nil {
		routerError = common.RouterErrorUnknown
	}
	count, _ := ctx.Value(attemptErrorCountKey{}).(*attemptErrorCount)
	if count == nil {
		common.EmitErrorMetric(routerError, chainID, origin)
		return
	}
	count.routerError, count.chainID, count.origin = routerError, chainID, origin
}

// emit counts the filed verdict, if any.
func (count *attemptErrorCount) emit() {
	if count == nil || count.routerError == nil {
		return
	}
	common.EmitErrorMetric(count.routerError, count.chainID, count.origin)
}
