package routersession

import (
	"context"
	"errors"
	"sort"
	"strconv"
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
type SharedStickyStore interface {
	Fetch(ctx context.Context, chainID, apiInterface, service, stickyID string) (provider string, epoch uint64, found bool, err error)
	PublishIfAbsent(ctx context.Context, chainID, apiInterface, service, stickyID, provider string, epoch uint64, ttl time.Duration) (winner string, winnerEpoch uint64, err error)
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

// StickyGapScope names a session's gap pin, the pin for the methods its own pin's provider has no url
// for in its config (node url methods lists). slot numbers the session's gap pins from 1, in the order
// they are walked: a later slot holds a provider for a method no earlier slot's provider has a url for.
// It is scope with a marker no service scope contains ("/" never appears in an add-on or extension
// name), so every pod derives the same fleet key, and the same local key, for one session and slot.
func StickyGapScope(scope string, slot int) string {
	return scope + "/gap" + strconv.Itoa(slot)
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

func (s *StickySessionStore) Delete(id string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	delete(s.sessions, id)
}

func (s *StickySessionStore) DeleteOldSessions(epoch uint64) {
	s.lock.Lock()
	defer s.lock.Unlock()
	for id, session := range s.sessions {
		if session.Epoch < epoch {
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
