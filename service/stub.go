package service

import (
	"strings"
	"sync"

	"github.com/guohuiyuan/music-lib/model"
	"github.com/guohuiyuan/music-lib/provider"
)

// SourceStub is an in-memory platform double used by local verification and
// tests. Every field is optional; only the capabilities exercised by the
// scenario need to be provided. A registered stub for a source name takes
// precedence over the built-in production adapter for that source.
//
// The registry is the injection seam that lets acceptance scenarios drive the
// real HTTP router with self-made platform stubs (partial failure, total
// failure, mixed concurrent qualities, route parity) without touching the
// network or the upstream music platforms.
type SourceStub struct {
	// Search replaces the song search for the source.
	Search SearchFunc
	// SearchPlaylist replaces playlist search for the source.
	SearchPlaylist SearchPlaylistFunc
	// SearchAlbum replaces album search for the source.
	SearchAlbum SearchPlaylistFunc
	// QualityOptions is the source's static quality catalog used by the
	// fallback-order logic. When nil the built-in catalog is used.
	QualityOptions []model.AudioQualityOption
	// QualityProvider replaces the quality-aware download resolver.
	QualityProvider provider.AudioQualityProvider
}

var (
	stubRegistryMu sync.RWMutex
	sourceStubs    = make(map[string]SourceStub)
)

func normalizeSourceName(source string) string {
	return strings.ToLower(strings.TrimSpace(source))
}

// RegisterSourceStub installs (or replaces) a platform stub for the given
// source name. The name is normalized (lower-cased and trimmed).
func RegisterSourceStub(source string, stub SourceStub) {
	name := normalizeSourceName(source)
	if name == "" {
		return
	}
	stubRegistryMu.Lock()
	defer stubRegistryMu.Unlock()
	sourceStubs[name] = stub
}

// UnregisterSourceStub removes a previously registered stub.
func UnregisterSourceStub(source string) {
	name := normalizeSourceName(source)
	stubRegistryMu.Lock()
	defer stubRegistryMu.Unlock()
	delete(sourceStubs, name)
}

// ResetSourceStubs removes every registered stub. It is intended for test
// cleanup so scenarios never leak doubles into each other.
func ResetSourceStubs() {
	stubRegistryMu.Lock()
	defer stubRegistryMu.Unlock()
	sourceStubs = make(map[string]SourceStub)
}

func lookupSourceStub(source string) (SourceStub, bool) {
	stubRegistryMu.RLock()
	defer stubRegistryMu.RUnlock()
	stub, ok := sourceStubs[normalizeSourceName(source)]
	return stub, ok
}
