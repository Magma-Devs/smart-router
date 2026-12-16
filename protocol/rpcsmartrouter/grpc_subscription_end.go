package rpcsmartrouter

import (
	"time"

	"github.com/magma-Devs/smart-router/utils"
)

// subscription_end for a client's gRPC server stream (docs/SUBSCRIPTION-END-EVENT.md). A gRPC client
// leaves its subscription through removeClientFromSubscription, which names why, or through
// cleanupSubscription, which reports the subscription's own reason (endsFor) for every client still
// on it. Both report a client as they take it out of connectedClients, under the subscription's
// lock. Stop reports every client still attached before it returns, ahead of the cleanup that
// releases them. A client's record goes as it is reported, so each client's end is written once.

// noteClientLocked keeps a client's record on the subscription it was just attached to. A nil
// record, from a caller that hands none, is not kept: that client's end writes no event. Caller
// holds sub.lock, or owns the subscription exclusively.
func (sub *grpcActiveSubscription) noteClientLocked(clientKey string, client *subscriptionClient, shared bool) {
	if client == nil {
		return
	}
	client.shared = shared
	if sub.clientRecords == nil {
		sub.clientRecords = make(map[string]*subscriptionClient)
	}
	sub.clientRecords[clientKey] = client
}

// endsFor records why the subscription itself is ending, unless a reason is recorded already.
// cleanupSubscription reports it for every client still attached.
func (sub *grpcActiveSubscription) endsFor(reason string) {
	sub.endReason.CompareAndSwap(nil, &reason)
}

// clientsEndReason is what a client still attached when the subscription is torn down reports.
func (sub *grpcActiveSubscription) clientsEndReason() string {
	if reason := sub.endReason.Load(); reason != nil {
		return *reason
	}
	return subscriptionEndSubscriptionClosed
}

// reportClientEndLocked writes clientKey's subscription_end with reason and drops its record. Called
// as the client leaves connectedClients; caller holds sub.lock.
func (dgm *DirectGRPCSubscriptionManager) reportClientEndLocked(sub *grpcActiveSubscription, clientKey, reason string) {
	client, kept := sub.clientRecords[clientKey]
	if !kept {
		return
	}
	delete(sub.clientRecords, clientKey)
	utils.LogEvent(subscriptionEndEvent, &subscriptionEnd{
		guid:         client.guid,
		connection:   client.connection,
		customer:     client.customer,
		chain:        dgm.chainID,
		apiInterface: dgm.apiInterface,
		method:       relayEndMethod(sub.methodPath, false),
		upstream:     dgm.endpointNames.name(sub.endpointURL),
		shared:       client.shared,
		endReason:    reason,
		duration:     time.Since(client.start),
		pushes:       client.pushes.Load(),
	})
}
