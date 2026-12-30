package routersession

import (
	"sort"
	"time"
)

// StateReasonRecord is what an endpoint remembers about one state reason (MAG-3986): when it was
// added and the block the endpoint was on at that moment. For head-stalled the block is the one the
// endpoint was stuck on, and the reason comes off only when the endpoint answers ABOVE it. That test
// is deliberately not "the stall counter went back to zero": the counter lives with the endpoint's
// tracker and restarts at zero whenever the tracker is recreated, which says nothing about the node.
type StateReasonRecord struct {
	Reason EndpointDisableReason
	Since  time.Time
	Block  int64
}

// heldByStateLocked reports whether any state reason holds the endpoint out. Caller must hold e.mu.
func (e *Endpoint) heldByStateLocked() bool {
	return len(e.stateReasons) > 0
}

// usableLocked reports whether selection may route to this endpoint: the event slot is enabled and
// no state reason holds. Caller must hold e.mu (read or write).
func (e *Endpoint) usableLocked() bool {
	return e.Enabled && !e.heldByStateLocked()
}

// lendRankLocked orders an endpoint for the last chance, best first: 0 in rotation, 1 switched on
// but held by a state reason (head-stalled: the node answers, a block behind), 2 switched off after
// repeated failures. It reads the kind of state, never a reason's name, so a reason added later
// takes the rank of its kind (MAG-4734). Caller must hold e.mu (read or write).
func (e *Endpoint) lendRankLocked() int {
	switch {
	case !e.Enabled:
		return 2
	case e.heldByStateLocked():
		return 1
	default:
		return 0
	}
}

// lendRank is lendRankLocked under e.mu.
func (e *Endpoint) lendRank() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.lendRankLocked()
}

// IsUsable reports, under e.mu, whether selection may route to this endpoint right now. It differs
// from IsEnabled, which describes only the event slot: an endpoint can be Enabled and still out of
// rotation because a state reason (head-stalled) holds.
func (e *Endpoint) IsUsable() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.usableLocked()
}

// ReturnsOnPolls reports, under e.mu, whether the endpoint is out of rotation for something the
// router's own latest-block polls lift. Switched off, it comes back on successful polls
// (RecordProbeVerdict); held head-stalled, on a block above the stuck one. A hold for
// verification-inconclusive is not one of these: verification alone owns it, and it can last as long
// as the node goes without reflection. As in ClearStateReasons it is the exception, so a reason added
// later counts until it is listed here.
func (e *Endpoint) ReturnsOnPolls() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if !e.Enabled {
		return true
	}
	for reason := range e.stateReasons {
		if reason != EndpointDisableVerificationInconclusive {
			return true
		}
	}
	return false
}

// AddStateReason records a state reason at the given time and block. It returns false, and changes
// nothing, when the reason is already held — the original time and block stand, so "how long has it
// been out" and "what block was it stuck on" keep describing the first observation.
func (e *Endpoint) AddStateReason(reason EndpointDisableReason, at time.Time, block int64) (added bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, held := e.stateReasons[reason]; held {
		return false
	}
	if e.stateReasons == nil {
		e.stateReasons = make(map[EndpointDisableReason]StateReasonRecord, 1)
	}
	e.stateReasons[reason] = StateReasonRecord{Reason: reason, Since: at, Block: block}
	e.countOutOfRotationLocked(reason)
	return true
}

// countOutOfRotationLocked records one more time the endpoint left rotation for reason (MAG-5244).
// Called on the edge only: the Enabled→false transition (disableLocked) and a state reason that was
// not held before (AddStateReason). Caller must hold e.mu for writing.
func (e *Endpoint) countOutOfRotationLocked(reason EndpointDisableReason) {
	if e.outOfRotationCounts == nil {
		e.outOfRotationCounts = make(map[EndpointDisableReason]uint64, 1)
	}
	e.outOfRotationCounts[reason]++
}

// RemoveStateReason drops one state reason. It returns false when the reason was not held. It never
// touches the event slot, so an endpoint that is also disabled for node-error stays disabled.
func (e *Endpoint) RemoveStateReason(reason EndpointDisableReason) (removed bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, held := e.stateReasons[reason]; !held {
		return false
	}
	delete(e.stateReasons, reason)
	return true
}

// StateReason returns the record of one state reason and whether it is held.
func (e *Endpoint) StateReason(reason EndpointDisableReason) (StateReasonRecord, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	rec, held := e.stateReasons[reason]
	return rec, held
}

// ClearStateReasons drops every state reason but verification-inconclusive, and returns how many it
// dropped. Only the operator reset calls it: no automatic path may clear a state reason it does not
// own. verification-inconclusive stays because verification alone owns it: the reset runs no check,
// so nothing has yet shown that the url serves the chain, and a url held for that must stay out of
// rotation and out of the cache (MAG-5134).
func (e *Endpoint) ClearStateReasons() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for reason := range e.stateReasons {
		if reason == EndpointDisableVerificationInconclusive {
			continue
		}
		delete(e.stateReasons, reason)
		n++
	}
	return n
}

// stateReasonsLocked lists the state reasons in a stable order (by reason name). Caller must hold
// e.mu.
func (e *Endpoint) stateReasonsLocked() []StateReasonRecord {
	if len(e.stateReasons) == 0 {
		return nil
	}
	out := make([]StateReasonRecord, 0, len(e.stateReasons))
	for _, rec := range e.stateReasons {
		out = append(out, rec)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Reason < out[j].Reason })
	return out
}
