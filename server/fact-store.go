package server

import (
	"sync"
	"time"

	"github.com/fastcat/wirelink/fact"

	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

// factStore is the concurrency-safe convergence point for the set of facts
// that the server configures peers and routes from.
//
// It keeps the two convergence paths required by wirelink strictly separate
// by provenance:
//
//   - local facts are the complete set currently produced by this node's own
//     collectors. They are replaced wholesale on every collection cycle, so a
//     fact this node no longer produces disappears from the local class only;
//   - remote facts are accepted from peers and indexed by the *direct source
//     peer* that sent them. A remote fact stays in the store until it expires,
//     is superseded by a later expiration for the same key from the same
//     source, or its source's generation is reset (peer restart).
//
// The effective set exposed to the pipeline is the merge of both classes by
// fact.Key, keeping the fact with the latest expiration, matching the historic
// fact.Set upsert behavior. Because remote facts are attributed to their
// source, replacing the local set or resetting one rebooted peer never deletes
// same-key facts still advertised by other nodes.
//
// All methods are safe for concurrent use; the pipeline normally applies
// chunks through a single goroutine, but the lock keeps direct callers and
// interleaved tests linearizable.
type factStore struct {
	mu sync.RWMutex

	// local is the latest complete collection of facts produced locally.
	local []*fact.Fact

	// remote maps a direct source peer key to the best (longest-lived) fact
	// known from that source, keyed by fact.Key.
	remote map[wgtypes.Key]map[fact.Key]*fact.Fact
}

// newFactStore creates an empty factStore.
func newFactStore() *factStore {
	return &factStore{
		remote: make(map[wgtypes.Key]map[fact.Key]*fact.Fact),
	}
}

// ReplaceLocal atomically replaces the locally-produced fact set. The caller
// owns the slice and must not mutate it afterwards (facts are treated as
// immutable once collected).
func (fs *factStore) ReplaceLocal(local []*fact.Fact) {
	fs.mu.Lock()
	fs.local = local
	fs.mu.Unlock()
}

// ApplyRemote records a trusted, not-yet-expired fact received directly from
// source. If the store already has a fact with the same key from that source
// with an equal or later expiration, nothing changes and false is returned.
// Otherwise the record is created or superseded and true is returned.
func (fs *factStore) ApplyRemote(source wgtypes.Key, f *fact.Fact, now time.Time) bool {
	if f == nil || !now.Before(f.Expires) {
		return false
	}
	k := fact.KeyOf(f)

	fs.mu.Lock()
	defer fs.mu.Unlock()

	byPeer, ok := fs.remote[source]
	if !ok {
		byPeer = make(map[fact.Key]*fact.Fact)
		fs.remote[source] = byPeer
	}
	current, ok := byPeer[k]
	if !ok || current.Expires.Before(f.Expires) {
		byPeer[k] = f
		return true
	}
	return false
}

// ResetPeer drops every remote fact attributed to source. It is used when a
// peer's alive boot id changes, meaning the peer restarted and its previous
// incarnation's knowledge can no longer be trusted. Facts sourced from other
// peers (including same-key facts they still broadcast) are unaffected.
// It returns the number of distinct keys that were dropped.
func (fs *factStore) ResetPeer(source wgtypes.Key) int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	dropped := len(fs.remote[source])
	delete(fs.remote, source)
	return dropped
}

// Expire removes remote records whose expiration has passed at now and
// returns how many records were removed. Local facts are not expired here:
// they are freshly recollected every cycle with a fresh TTL and replaced
// wholesale.
func (fs *factStore) Expire(now time.Time) int {
	removed := 0
	fs.mu.Lock()
	defer fs.mu.Unlock()
	for peer, byKey := range fs.remote {
		for k, f := range byKey {
			if !now.Before(f.Expires) {
				delete(byKey, k)
				removed++
			}
		}
		if len(byKey) == 0 {
			delete(fs.remote, peer)
		}
	}
	return removed
}

// SnapshotSet returns the merged, still-valid fact set as a fact.Set. The
// returned map is a fresh copy; the fact pointers are shared with the store and
// must be treated as read-only.
func (fs *factStore) SnapshotSet(now time.Time) fact.Set {
	fs.mu.RLock()
	merged := make([]*fact.Fact, 0, len(fs.local))
	for _, f := range fs.local {
		if f != nil && now.Before(f.Expires) {
			merged = append(merged, f)
		}
	}
	for _, byKey := range fs.remote {
		for _, f := range byKey {
			if f != nil && now.Before(f.Expires) {
				merged = append(merged, f)
			}
		}
	}
	fs.mu.RUnlock()
	return fact.SetOf(merged)
}

// Snapshot returns the merged, still-valid fact set as a deduplicated slice,
// with the latest-expiration fact winning for each key.
func (fs *factStore) Snapshot(now time.Time) []*fact.Fact {
	return fact.MergeList(fs.snapshotFacts(now))
}

// snapshotFacts collects all valid facts from both provenance classes without
// deduplication.
func (fs *factStore) snapshotFacts(now time.Time) []*fact.Fact {
	fs.mu.RLock()
	defer fs.mu.RUnlock()
	total := len(fs.local)
	for _, byKey := range fs.remote {
		total += len(byKey)
	}
	out := make([]*fact.Fact, 0, total)
	for _, f := range fs.local {
		if f != nil && now.Before(f.Expires) {
			out = append(out, f)
		}
	}
	for _, byKey := range fs.remote {
		for _, f := range byKey {
			if f != nil && now.Before(f.Expires) {
				out = append(out, f)
			}
		}
	}
	return out
}

// RemoteKeyCount reports how many remote keys are currently tracked for a
// source (used by tests and diagnostics).
func (fs *factStore) RemoteKeyCount(source wgtypes.Key) int {
	fs.mu.RLock()
	defer fs.mu.RUnlock()
	return len(fs.remote[source])
}
