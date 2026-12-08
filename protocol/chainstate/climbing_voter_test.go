package chainstate

import (
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/stretchr/testify/require"
)

// MAG-4632: with two or more voters and no majority, Recompute moves the tip past the fresh-tip guard
// only when nothing has vouched for the tip for a TTL (no majority confirmed it, and its block did not
// change) and a voter above the guard is climbing: a run of answers above the guard, within the bound,
// whose head went up after the tip lost its voucher. A url that stands still above the tip, one absurd
// block, and a majority are all left alone.

const climbBlockTime = 12 * time.Second

// climbPod is the urls of one interface as the router feeds their answers to ChainState: each url's
// endpointtip entry (the highest block it answered, refreshed by an equal answer; a lower one is
// dropped while the entry is fresh), the OnTipObservation feed (SetLatestBlock, when the entry took
// the block), the OnAnswer feed (NoteAnswer, every answer), and the consensus loop reading every
// url's entry once a block time.
type climbPod struct {
	t       *testing.T
	cs      *ChainState
	clk     *fakeClock
	store   *endpointtip.Store
	urls    map[string]struct{}
	elapsed time.Duration
	// blockTime is the chain's block time, and the consensus loop's tick; poll is how often every url
	// answers. A block is two polls, so the tick has a poll of its own in the middle of a block.
	blockTime, poll time.Duration
}

// head is one url's answer at a poll; block 0 is a url that does not answer.
type head struct {
	url   string
	block int64
}

// newClimbPod is a pod on a 12 s chain: outlier limit 100 blocks, TTL 2 minutes.
func newClimbPod(t *testing.T) *climbPod {
	t.Helper()
	p := newClimbPodFor(t, "ETH1", climbBlockTime)
	require.Equal(t, int64(100), p.cs.cfg.OutlierThreshold)
	require.Equal(t, 2*time.Minute, p.cs.cfg.TTL)
	require.Equal(t, 2*time.Minute, p.cs.unvouchedWait(), "past the floor, the wait is the TTL")
	return p
}

func newClimbPodFor(t *testing.T, chainID string, blockTime time.Duration) *climbPod {
	t.Helper()
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	cs := NewWithClock(chainID, DefaultConfig(blockTime), clk.now)
	return &climbPod{
		t: t, cs: cs, clk: clk, store: endpointtip.NewStore(), urls: map[string]struct{}{},
		blockTime: blockTime, poll: blockTime / 2,
	}
}

func (p *climbPod) answer(url string, block int64) {
	p.urls[url] = struct{}{}
	tip := endpointtip.Tip{Block: block, ObservedAt: p.clk.now(), Source: endpointtip.SourcePoll}
	if p.store.Set(url, tip, p.cs.cfg.StalenessWindow) {
		p.cs.SetLatestBlock(block)
	}
	p.cs.NoteAnswer(url, block)
}

func (p *climbPod) votes() []BlockObservation {
	votes := make([]BlockObservation, 0, len(p.urls))
	for url := range p.urls {
		if tip, ok := p.store.Get(url); ok {
			votes = append(votes, BlockObservation{URL: url, Block: tip.Block, ObservedAt: tip.ObservedAt})
		}
	}
	return votes
}

// run plays d of the pod's life: a poll of every url each poll interval, in the order heads gives them, and
// a consensus tick each block time. The tick comes with the poll in the middle of a block, not the one
// that brings a new block: the router's loop is not in step with the chain, and a tick that always met
// a tip taken that instant would find the bound at its lowest every time. heads and check get the time
// since the pod started, and check runs after every poll (and after the tick, on a poll that has one).
// The first poll of a pod is at 0.
func (p *climbPod) run(d time.Duration, heads func(at time.Duration) []head, check func(at time.Duration, tip int64)) {
	p.t.Helper()
	end := p.elapsed + d
	for {
		for _, h := range heads(p.elapsed) {
			if h.block > 0 {
				p.answer(h.url, h.block)
			}
		}
		if p.elapsed%p.blockTime == p.poll {
			p.cs.Recompute(p.votes())
		}
		tip, fresh := p.cs.GetLatestBlock()
		require.True(p.t, fresh, "at %s: the tip must stay fresh", p.elapsed)
		check(p.elapsed, tip)
		if p.elapsed+p.poll > end {
			return
		}
		p.elapsed += p.poll
		p.clk.advance(p.poll)
	}
}

// climbing is a head that starts at block and goes up one block every blockTime, counted from since.
func climbing(blockTime time.Duration, block int64, since, at time.Duration) int64 {
	return block + int64((at-since)/blockTime)
}

// A pod starts, and the frozen url answers first: its block is the tip, the healthy url is 150 ahead,
// past the guard, and the frozen url's repeats keep the tip fresh. Before, nothing moved the tip but the
// head-stall step taking the frozen url's votes away. The tip now gives way by itself: it holds for the
// TTL, and follows the healthy url from its first rise after that.
func TestRecompute_ClimbingVoterTakesTheTipAFrozenURLHolds(t *testing.T) {
	p := newClimbPod(t)
	healthy := func(at time.Duration) int64 { return climbing(climbBlockTime, 5150, 0, at) }
	p.run(time.Hour,
		func(at time.Duration) []head {
			return []head{{"frozen", 5000}, {"healthy", healthy(at)}}
		},
		func(at time.Duration, tip int64) {
			switch {
			case at <= p.cs.unvouchedWait()-climbBlockTime:
				require.Equal(t, int64(5000), tip, "at %s: the tip holds until nothing has vouched for it for a TTL", at)
				require.True(t, p.cs.provisional, "at %s: the first answer of a pod is unchecked", at)
			case at >= p.cs.unvouchedWait()+2*climbBlockTime:
				require.Equal(t, healthy(at), tip, "at %s: the tip follows the url that climbs", at)
				require.False(t, p.cs.provisional, "at %s: a tip the pull-up set is checked", at)
			}
		})
}

// The same after a long agreement, the shape of one production case: two urls stuck on one block for
// 70 minutes, agreeing, so the baseline vouches for the tip throughout; then one recovers 700 blocks
// ahead. The guard holds for a TTL after the two split, not a TTL after the tip was taken, and then the
// tip follows the url that recovered.
func TestRecompute_ClimbingVoterWaitsATTLFromTheLastAgreement(t *testing.T) {
	p := newClimbPod(t)
	const split = 70 * time.Minute
	recovered := func(at time.Duration) int64 { return climbing(climbBlockTime, 9700, split, at) }
	p.run(split+time.Hour,
		func(at time.Duration) []head {
			if at < split {
				return []head{{"a", 9000}, {"b", 9000}}
			}
			return []head{{"a", recovered(at)}, {"b", 9000}}
		},
		func(at time.Duration, tip int64) {
			switch {
			case at <= split+p.cs.unvouchedWait()-2*climbBlockTime:
				require.Equal(t, int64(9000), tip, "at %s: the agreement vouched for the tip until the urls split", at)
			case at >= split+p.cs.unvouchedWait()+2*climbBlockTime:
				require.Equal(t, recovered(at), tip, "at %s: the tip follows the url that recovered", at)
			}
		})
}

// A url above the guard that stands still does not take the tip, whatever it did before the tip lost
// its voucher: of two urls that stand still nothing says which is right.
func TestRecompute_ClimbingVoterMustBeClimbingNow(t *testing.T) {
	const climbedFor = time.Minute // shorter than the TTL: every rise comes while the tip is still vouched for
	for name, above := range map[string]func(at time.Duration) int64{
		"repeats one block": func(time.Duration) int64 { return 5300 },
		"climbed, then repeats its last block": func(at time.Duration) int64 {
			return climbing(climbBlockTime, 5300, 0, min(at, climbedFor))
		},
		"climbed, then stopped answering": func(at time.Duration) int64 {
			if at > climbedFor {
				return 0
			}
			return climbing(climbBlockTime, 5300, 0, at)
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := newClimbPod(t)
			p.run(2*time.Hour,
				func(at time.Duration) []head { return []head{{"frozen", 5000}, {"above", above(at)}} },
				func(at time.Duration, tip int64) {
					require.Equal(t, int64(5000), tip, "at %s: a url that stands still does not take the tip", at)
				})
		})
	}
}

// MAG-4632 on a pod of two urls and a quiet chain: both agree, then one answers above the guard for a
// while, climbing, and goes back to the chain's block. Its return ends its run, so when the tip loses
// its voucher a TTL after the two split there is nothing to follow.
func TestRecompute_ClimbingVoterThatReturnsToTheTipIsNotFollowed(t *testing.T) {
	p := newClimbPod(t)
	const lieFrom, lieFor = 10 * time.Minute, 24 * time.Second
	p.run(2*time.Hour,
		func(at time.Duration) []head {
			wrong := int64(5000)
			if at >= lieFrom && at < lieFrom+lieFor {
				wrong = climbing(climbBlockTime, 5200, lieFrom, at)
			}
			return []head{{"honest", 5000}, {"wrong", wrong}}
		},
		func(at time.Duration, tip int64) {
			require.Equal(t, int64(5000), tip, "at %s: answers above the guard that stopped move nothing", at)
		})
}

// A block the chain could not have reached never starts a run, so a url that answers one, climbing
// for hours with no agreement, is never followed: the bound keeps it out, as it does for a sole voter.
func TestRecompute_ClimbingVoterPastTheBoundIsNeverFollowed(t *testing.T) {
	p := newClimbPod(t)
	p.run(2*time.Hour,
		func(at time.Duration) []head {
			return []head{{"honest", 5000}, {"absurd", climbing(climbBlockTime, 1_000_005_000, 0, at)}}
		},
		func(at time.Duration, tip int64) {
			require.Equal(t, int64(5000), tip, "at %s: a block past the bound is an outlier however it climbs", at)
		})
}

// A tip that moves is vouched for by its own movement: two urls that both climb, too far apart to agree
// and with the higher past the guard, leave the tip with the url it follows. Nothing here says the
// higher url is right, and the tip is not standing still.
func TestRecompute_ClimbingVoterLeavesATipThatMoves(t *testing.T) {
	p := newClimbPod(t)
	lower := func(at time.Duration) int64 { return climbing(climbBlockTime, 5000, 0, at) }
	p.run(2*time.Hour,
		func(at time.Duration) []head {
			return []head{{"lower", lower(at)}, {"higher", climbing(climbBlockTime, 5150, 0, at)}}
		},
		func(at time.Duration, tip int64) {
			require.Equal(t, lower(at), tip, "at %s: a moving tip keeps its guard", at)
		})
}

// A majority is not overruled: two frozen urls that agree out of three keep the baseline, the baseline
// vouches for the tip at every tick, and the healthy url is not followed. Telling this from two honest
// urls on a quiet chain beside one that climbs wrongly is left to a person.
func TestRecompute_ClimbingVoterDoesNotOverruleAMajority(t *testing.T) {
	p := newClimbPod(t)
	p.run(2*time.Hour,
		func(at time.Duration) []head {
			return []head{{"frozen-1", 5000}, {"frozen-2", 5000}, {"healthy", climbing(climbBlockTime, 5150, 0, at)}}
		},
		func(at time.Duration, tip int64) {
			require.Equal(t, int64(5000), tip, "at %s: the majority's block stays the tip", at)
		})
}

// With several urls climbing above the guard, too far apart to agree, the tip goes to the lowest of
// them, so every url that climbs is at or above the tip afterwards. From then on the tip moves, so the
// higher url stays past the guard.
func TestRecompute_ClimbingVoterTakesTheLowestOfSeveral(t *testing.T) {
	p := newClimbPod(t)
	lowest := func(at time.Duration) int64 { return climbing(climbBlockTime, 5300, 0, at) }
	p.run(time.Hour,
		func(at time.Duration) []head {
			return []head{{"frozen", 5000}, {"higher", climbing(climbBlockTime, 5700, 0, at)}, {"lower", lowest(at)}}
		},
		func(at time.Duration, tip int64) {
			switch {
			case at <= p.cs.unvouchedWait()-climbBlockTime:
				require.Equal(t, int64(5000), tip, "at %s", at)
			case at >= p.cs.unvouchedWait()+2*climbBlockTime:
				require.Equal(t, lowest(at), tip, "at %s: the tip follows the lowest url that climbs", at)
			}
		})
}

// fastBlockTime is a sub-second chain: its TTL is 4 s and its outlier limit the 512-block ceiling.
const fastBlockTime = 400 * time.Millisecond

func newFastClimbPod(t *testing.T) *climbPod {
	t.Helper()
	p := newClimbPodFor(t, "SOLANA", fastBlockTime)
	require.Equal(t, int64(512), p.cs.cfg.OutlierThreshold)
	require.Equal(t, 4*time.Second, p.cs.cfg.TTL)
	require.Equal(t, 30*time.Second, p.cs.unvouchedWait(), "the wait never goes under the floor")
	return p
}

// On a fast chain the TTL is a few seconds, and the wait is floored at 30 s: the tip a frozen url
// holds gives way 30 s after it lost its voucher, not 4 s.
func TestRecompute_ClimbingVoterWaitsAtLeastThirtySeconds(t *testing.T) {
	p := newFastClimbPod(t)
	healthy := func(at time.Duration) int64 { return climbing(fastBlockTime, 1_000_600, 0, at) }
	p.run(2*time.Minute,
		func(at time.Duration) []head {
			return []head{{"frozen", 1_000_000}, {"healthy", healthy(at)}}
		},
		func(at time.Duration, tip int64) {
			switch {
			case at <= 29*time.Second:
				require.Equal(t, int64(1_000_000), tip, "at %s: the tip holds for the floor, far past the 4 s TTL", at)
			case at >= 31*time.Second:
				require.Equal(t, healthy(at), tip, "at %s: the tip follows the url that climbs", at)
			}
		})
}

// What the floor is for. A healthy node's head answer on a fast chain stands still for seconds at a
// time (up to 19 s seen on Solana) and then jumps forward. On a pod of two urls, the other answers a
// wrong block 600 ahead and climbs. While the honest url pauses, no majority forms and the tip does
// not move, for longer than the 4 s TTL: with the TTL as the wait the wrong url would take the tip at
// each pause. With the floor the pause ends first, the tip moves with the honest url, and its
// movement vouches for it again.
func TestRecompute_ClimbingVoterDoesNotTakeTheTipInAHealthyPause(t *testing.T) {
	p := newFastClimbPod(t)
	const lieFrom = 10 * time.Second
	const pauseEvery, pauseFor = 40 * time.Second, 19 * time.Second
	chain := func(at time.Duration) int64 { return climbing(fastBlockTime, 1_000_000, 0, at) }
	// honest follows the chain, except that every 40 s its answer stands still for 19 s.
	honest := func(at time.Duration) int64 {
		if at >= lieFrom && (at-lieFrom)%pauseEvery < pauseFor {
			return chain(at - (at-lieFrom)%pauseEvery)
		}
		return chain(at)
	}
	p.run(10*time.Minute,
		func(at time.Duration) []head {
			wrong := chain(at)
			if at >= lieFrom {
				wrong += 600
			}
			return []head{{"honest", honest(at)}, {"wrong", wrong}}
		},
		func(at time.Duration, tip int64) {
			require.Equal(t, honest(at), tip, "at %s: the tip stays with the honest url through its pauses", at)
		})
}

// The debug time warp ages the tip's voucher as it ages every other ChainState window. A warp of 90 s,
// short of the TTL so the tip itself stays fresh, leaves the tip unvouched 30 s into the pod's life
// instead of 120 s, and the healthy url's next rise takes it.
func TestRecompute_ClimbingVoterHonoursTheDebugWarp(t *testing.T) {
	p := newClimbPod(t)
	const warp = 90 * time.Second
	p.cs.SetDebugClockOffset(warp)
	healthy := func(at time.Duration) int64 { return climbing(climbBlockTime, 5150, 0, at) }
	p.run(10*time.Minute,
		func(at time.Duration) []head { return []head{{"frozen", 5000}, {"healthy", healthy(at)}} },
		func(at time.Duration, tip int64) {
			switch {
			case at <= p.cs.unvouchedWait()-warp-climbBlockTime:
				require.Equal(t, int64(5000), tip, "at %s", at)
			case at >= p.cs.unvouchedWait()-warp+2*climbBlockTime:
				require.Equal(t, healthy(at), tip, "at %s: the warp aged the voucher out, and the next rise took the tip", at)
			}
		})
}
