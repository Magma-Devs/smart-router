package routersession

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestStickySessionStore_Clear backs the /debug/reset-all promise that every
// sticky-session affinity is dropped on demand, independent of epoch.
// DeleteOldSessions only purges sessions older than the given epoch — Clear is
// the unconditional variant tests need.
func TestStickySessionStore_Clear(t *testing.T) {
	s := NewStickySessionStore()
	s.Set("a", &StickySession{Provider: "p1", Epoch: 5})
	s.Set("b", &StickySession{Provider: "p2", Epoch: 999})

	s.Clear()

	_, okA := s.Get("a")
	_, okB := s.Get("b")
	require.False(t, okA, "Clear must drop all sticky sessions")
	require.False(t, okB, "Clear must drop all sticky sessions regardless of epoch")
}

func TestStickySessionStore_ClearEmpty(t *testing.T) {
	s := NewStickySessionStore()
	require.NotPanics(t, func() { s.Clear() })
}

// DeleteProvider drops an affinity only while it names the provider: an affinity another request
// moved to a different provider meanwhile stays (MAG-4730).
func TestStickySessionStore_DeleteProvider(t *testing.T) {
	s := NewStickySessionStore()
	s.Set("a", &StickySession{Provider: "p1"})
	s.Set("b", &StickySession{Provider: "p2"})

	s.DeleteProvider("a", "p1")
	s.DeleteProvider("b", "p1")
	s.DeleteProvider("missing", "p1")

	_, okA := s.Get("a")
	require.False(t, okA, "the affinity named the provider")
	b, okB := s.Get("b")
	require.True(t, okB, "the affinity names another provider")
	require.Equal(t, "p2", b.Provider)
}
