package routersession

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/magma-Devs/smart-router/utils"
)

type StickySession struct {
	Provider string
	Epoch    uint64
	// Confirmed reports whether the fleet-wide store agreed this pod may route the session to
	// Provider — either the claim was read from the store, or this pod wrote it and won.
	//
	// It is what makes the local table safe to answer from without a network call on every
	// relay. An unconfirmed pin is this pod's private opinion, which under cross-pod stickiness
	// is exactly the split the feature removes, so it is never routed on. Pins created before
	// the feature was enabled, and those the subscription managers create for their own
	// connection-scoped affinity, are unconfirmed and keep their original single-pod meaning.
	Confirmed bool
	// Expires is when this pod stops trusting a confirmed claim: the moment the registry said it
	// will forget it (MAG-4128). The registry reports how long the claim still has to live, and
	// the pod counts that from when it SENT the request, so its copy always ends a little before
	// the registry's and no pod routes on a claim the registry has already dropped.
	//
	// Zero means no such moment is known, and the pin is judged by its Epoch as before: a pin
	// that is not a fleet claim at all, or a claim read from a cache server older than the field.
	Expires time.Time
	// CheckedAt is when this pod last asked the registry about a confirmed claim. A peer may have
	// moved the session since (SharedStickyStore.Replace), so the copy is read again once it is
	// stickyClaimRecheckInterval old (TakeRecheck).
	CheckedAt time.Time
}

// ErrStickyUnavailable means the fleet-wide claim for a session could not be established: the
// store was unreachable, or it refused the claim. It is deliberately NOT "no claim exists" —
// serving a sticky request without knowing the fleet's claim is the silent split the feature
// exists to prevent, so callers fail the request instead.
var ErrStickyUnavailable = errors.New("sticky session claim could not be established")

// SharedStickyStore is the fleet-wide claim registry, satisfied by the cache backends. Nil
// disables cross-pod stickiness and leaves the pod-local behaviour untouched.
//
// Fetch returns the live claim; found=false is a normal miss, an error means "could not
// determine" and must never be collapsed into a miss. PublishIfAbsent claims provider for
// stickyId first-writer-wins and returns the EFFECTIVE claim, so a caller that lost the race
// learns the winner from its own write and adopts it in the same request.
//
// Replace is PublishIfAbsent for a claim whose upstream, dead, cannot serve the session any more:
// it takes the place of the claim only while that claim still names dead, in one atomic step, so
// two pods moving one session end on one upstream. A registry that cannot do it (a cache server
// older than MAG-6881) returns the claim it holds, which still names dead.
//
// All three also return timeLeft, how long the registry will still hold the claim they return, and
// the two writes return created, true only when this call stored the claim. A registry that
// cannot say (a cache server older than MAG-4128) returns timeLeft zero, and created then means
// nothing: the caller falls back to the claim's epoch and to comparing upstream names.
type SharedStickyStore interface {
	Fetch(ctx context.Context, chainID, apiInterface, service, stickyID string) (provider string, epoch uint64, timeLeft time.Duration, found bool, err error)
	PublishIfAbsent(ctx context.Context, chainID, apiInterface, service, stickyID, provider string, epoch uint64, ttl time.Duration) (winner string, winnerEpoch uint64, timeLeft time.Duration, created bool, err error)
	Replace(ctx context.Context, chainID, apiInterface, service, stickyID, dead, provider string, epoch uint64, ttl time.Duration) (winner string, winnerEpoch uint64, timeLeft time.Duration, created bool, err error)
}

// StickyServiceScope names the capability class a claim belongs to: the add-on plus the sorted
// extension set. Selection is filtered by both, so an upstream that serves the base collection
// may be unable to serve an archive or debug call. Claims are therefore per class — one claim
// spanning them would pin a session to an upstream that cannot answer half of it, and because a
// resolved claim is enforced as a hard pin, that half fails for as long as the claim lives.
//
// Extensions are sorted so two pods handed the same set in a different order agree on the key.
func StickyServiceScope(addon string, extensions []string) string {
	if addon == "" && len(extensions) == 0 {
		return "base"
	}
	sorted := append([]string(nil), extensions...)
	sort.Strings(sorted)
	return addon + "+" + strings.Join(sorted, ",")
}

// StickyLocalKey scopes the POD-LOCAL pin table the same way the fleet key is scoped. Without
// it the local fast path would answer an archive request from a claim made for a plain one, and
// the wedge this scoping removes would simply move from the registry into the local table.
// NUL separates because it cannot appear in either half.
func StickyLocalKey(scope, stickyID string) string {
	return scope + "\x00" + stickyID
}

// StickyIDDigest is the opaque key a session id travels under. The raw id is chosen by the
// client and may identify an end user, so it never leaves the process.
func StickyIDDigest(stickyID string) string {
	return utils.Digest(stickyID, 16)
}

type StickySessionStore struct {
	lock     sync.RWMutex
	sessions map[string]*StickySession
}

func NewStickySessionStore() *StickySessionStore {
	return &StickySessionStore{
		sessions: make(map[string]*StickySession),
	}
}

func (s *StickySessionStore) Get(id string) (*StickySession, bool) {
	s.lock.RLock()
	defer s.lock.RUnlock()
	session, exists := s.sessions[id]
	return session, exists
}

func (s *StickySessionStore) Set(id string, session *StickySession) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.sessions[id] = session
}

// TakeRecheck reports whether id's affinity was last checked at least interval ago, and marks it
// checked now. One caller per interval is told to read the registry, and the others keep answering
// from memory meanwhile: a slow or unreachable registry costs a session one wait per interval, not
// one per request. The entry is replaced and not written to, because readers hold it unlocked.
func (s *StickySessionStore) TakeRecheck(id string, interval time.Duration) bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	session, exists := s.sessions[id]
	now := time.Now()
	if !exists || now.Sub(session.CheckedAt) < interval {
		return false
	}
	checked := *session
	checked.CheckedAt = now
	s.sessions[id] = &checked
	return true
}

func (s *StickySessionStore) Delete(id string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	delete(s.sessions, id)
}

// DeleteProvider drops id's affinity only while it names provider, so an affinity another
// request has moved meanwhile stays.
func (s *StickySessionStore) DeleteProvider(id, provider string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if session, exists := s.sessions[id]; exists && session.Provider == provider {
		delete(s.sessions, id)
	}
}

// DeleteOldSessions drops the pins nothing routes on any more: a pin made before epoch, or, for
// a fleet claim that carries its own end (Expires), one whose end has passed. Such a claim is
// kept across the epoch boundary on purpose: dropping it there would send the session's next
// request back to the registry for a claim this pod already holds.
func (s *StickySessionStore) DeleteOldSessions(epoch uint64) {
	s.lock.Lock()
	defer s.lock.Unlock()
	now := time.Now()
	for id, session := range s.sessions {
		old := session.Epoch < epoch
		if !session.Expires.IsZero() {
			old = !now.Before(session.Expires)
		}
		if old {
			utils.FormatTrace("deleting sticky session", utils.LogAttr("id", id))
			delete(s.sessions, id)
		}
	}
}

// Clear drops every sticky session affinity, regardless of epoch.
// Used by the /debug/reset-all endpoint to return the router to a clean state.
func (s *StickySessionStore) Clear() {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.sessions = make(map[string]*StickySession)
}

// Len returns the current number of sticky-session affinities. Used by the
// CSM state-size gauge publisher (MAG-1762) so integration tests can verify
// /debug/reset-all emptied the store.
func (s *StickySessionStore) Len() int {
	s.lock.RLock()
	defer s.lock.RUnlock()
	return len(s.sessions)
}
