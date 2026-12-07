package matchmake

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/tengen-io/server/models"
)

// pairKey returns the unordered pair of request ids for easy assertion.
func pairKey(a, b string) [2]string {
	if a > b {
		return [2]string{b, a}
	}
	return [2]string{a, b}
}

func matchedIDSet(matches []match) map[[2]string]bool {
	out := make(map[[2]string]bool)
	for _, m := range matches {
		out[pairKey(m.i.Id, m.j.Id)] = true
	}
	return out
}

func TestPlanPairs_BestRankDeltaOpponent(t *testing.T) {
	// A(rank 10, delta 10) has eligible opponents B(rank 11, d=1),
	// C(rank 15, d=5) and D(rank 20, d=10 boundary). It must pick B, the
	// smallest rank difference, leaving C and D unmatched this scan.
	reqs := []models.MatchmakingRequest{
		r(1, 1, 10, 10),
		r(2, 2, 11, 10),
		r(3, 3, 15, 10),
		r(4, 4, 20, 10),
	}

	matches := planPairs(reqs)
	// Request 1 must take the closest opponent (request 2); the remaining
	// compatible pair (3,4) is formed in the same scan.
	assert.Len(t, matches, 2)
	set := matchedIDSet(matches)
	assert.True(t, set[pairKey("1", "2")],
		"request 1 should pair with the closest eligible opponent (request 2)")
	assert.True(t, set[pairKey("3", "4")], "remaining requests 3 and 4 should pair")
}

func TestPlanPairs_InclusiveRankBoundary(t *testing.T) {
	cases := []struct {
		name     string
		aRank    int
		aDelta   int
		bRank    int
		bDelta   int
		wantPair bool
	}{
		{
			name:     "difference exactly equals both deltas",
			aRank:    10,
			aDelta:   5,
			bRank:    15,
			bDelta:   5,
			wantPair: true,
		},
		{
			name:     "difference exactly equals one side delta",
			aRank:    10,
			aDelta:   4,
			bRank:    14,
			bDelta:   9,
			wantPair: true,
		},
		{
			name:     "difference exceeds the stricter delta",
			aRank:    10,
			aDelta:   4,
			bRank:    15,
			bDelta:   5,
			wantPair: false,
		},
		{
			name:     "difference exceeds both deltas",
			aRank:    10,
			aDelta:   2,
			bRank:    20,
			bDelta:   3,
			wantPair: false,
		},
		{
			name:     "equal ranks always compatible when delta positive",
			aRank:    7,
			aDelta:   1,
			bRank:    7,
			bDelta:   1,
			wantPair: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reqs := []models.MatchmakingRequest{
				r(1, 1, tc.aRank, tc.aDelta),
				r(2, 2, tc.bRank, tc.bDelta),
			}
			matches := planPairs(reqs)
			if tc.wantPair {
				assert.Len(t, matches, 1)
				assert.True(t, matchedIDSet(matches)[pairKey("1", "2")])
			} else {
				assert.Empty(t, matches)
			}
		})
	}
}

func TestPlanPairs_EachRequestAtMostOnce(t *testing.T) {
	// A chain of close ranks where a naive double-assignment could reuse a
	// request. The planner must return a disjoint matching.
	reqs := []models.MatchmakingRequest{
		r(1, 1, 10, 100),
		r(2, 2, 11, 100),
		r(3, 3, 12, 100),
		r(4, 4, 13, 100),
		r(5, 5, 14, 100),
		r(6, 6, 15, 100),
	}

	matches := planPairs(reqs)

	seen := make(map[string]int)
	for _, m := range matches {
		seen[m.i.Id]++
		seen[m.j.Id]++
	}
	for id, n := range seen {
		assert.Equal(t, 1, n, "request %s participated %d times", id, n)
	}
	// 6 requests -> 3 disjoint pairs.
	assert.Len(t, matches, 3)
}

func TestPlanPairs_GreedyOrderPicksClosestForFirstRequest(t *testing.T) {
	// Request 1's closest eligible opponent is request 3 (d=1) even though
	// request 2 (d=2) appears earlier in the slice.
	reqs := []models.MatchmakingRequest{
		r(1, 1, 10, 10),
		r(2, 2, 12, 10),
		r(3, 3, 11, 10),
	}
	matches := planPairs(reqs)
	assert.Len(t, matches, 1)
	assert.True(t, matchedIDSet(matches)[pairKey("1", "3")])
}
