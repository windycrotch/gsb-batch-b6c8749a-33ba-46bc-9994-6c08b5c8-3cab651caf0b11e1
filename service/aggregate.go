package service

import (
	"fmt"
	"strings"
	"sync"

	"github.com/guohuiyuan/music-lib/model"
)

// SourceFailure describes one platform that could not contribute results to a
// search aggregation. The Reason is the platform/transport error message and is
// safe to expose to callers (it is also returned in the HTTP response body,
// never only written to logs).
type SourceFailure struct {
	Source string `json:"source"`
	Reason string `json:"reason"`
}

// SearchAggregate is the merged outcome of a concurrent multi-source search.
// Results keep their originating Source tag; Failures lists every requested
// source that returned an error or had no search adapter.
type SearchAggregate struct {
	SearchType       string
	Keyword          string
	Sources          []string
	Songs            []model.Song
	Playlists        []model.Playlist
	Albums           []model.Playlist
	Failures         []SourceFailure
	SucceededSources int
}

// AllFailed reports whether every requested source ended with a failure. When
// true the caller must not present the response as a successful aggregation.
func (a SearchAggregate) AllFailed() bool {
	return len(a.Sources) > 0 && len(a.Failures) == len(a.Sources)
}

// Partial reports that at least one source failed while at least one source was
// queried successfully.
func (a SearchAggregate) Partial() bool {
	return len(a.Failures) > 0 && !a.AllFailed()
}

// NormalizeSourceList trims and lower-cases source names, drops empty entries
// and removes duplicate names while preserving first-seen request order.
func NormalizeSourceList(sources []string) []string {
	result := make([]string, 0, len(sources))
	seen := make(map[string]struct{}, len(sources))
	for _, raw := range sources {
		source := normalizeSourceName(raw)
		if source == "" {
			continue
		}
		if _, exists := seen[source]; exists {
			continue
		}
		seen[source] = struct{}{}
		result = append(result, source)
	}
	return result
}

type sourceOutcome struct {
	songs     []model.Song
	playlists []model.Playlist
	albums    []model.Playlist
	failure   error
}

// AggregateSearch fans a search out to every requested source concurrently,
// collects both the returned results and per-source failures, and merges the
// outcomes deterministically in requested-source order.
//
// Guarantees:
//   - A failing or timing-out source is recorded in Failures with its reason
//     instead of being silently dropped.
//   - Every merged item has Source forced to the source it was fetched from, so
//     a provider that leaves Source empty or returns a stale/wrong tag cannot
//     cross-contaminate sources.
//   - Exact duplicate rows from the same source (same source-scoped identity)
//     are collapsed. The same work on different platforms is intentionally
//     kept as separate, correctly tagged entries.
//   - Each goroutine writes its own outcome slot; there is no shared mutable
//     result slice, so concurrent aggregation calls cannot race or overwrite
//     each other.
func AggregateSearch(searchType, keyword string, sources []string) SearchAggregate {
	sources = NormalizeSourceList(sources)

	agg := SearchAggregate{
		SearchType: searchType,
		Keyword:    keyword,
		Sources:    sources,
		Failures:   make([]SourceFailure, 0),
	}
	if len(sources) == 0 {
		return agg
	}

	outcomes := make([]sourceOutcome, len(sources))
	var wg sync.WaitGroup
	for index, source := range sources {
		wg.Add(1)
		go func(i int, src string) {
			defer wg.Done()
			outcomes[i] = collectSourceOutcome(searchType, keyword, src)
		}(index, source)
	}
	wg.Wait()

	seenSongs := make(map[string]struct{})
	seenPlaylists := make(map[string]struct{})
	seenAlbums := make(map[string]struct{})

	for index, source := range sources {
		outcome := outcomes[index]
		if outcome.failure != nil {
			agg.Failures = append(agg.Failures, SourceFailure{
				Source: source,
				Reason: outcome.failure.Error(),
			})
			continue
		}
		agg.SucceededSources++

		switch searchType {
		case "album":
			for _, album := range outcome.albums {
				album.Source = source
				key := playlistDedupKey(source, album.ID, album.Name)
				if _, duplicated := seenAlbums[key]; duplicated {
					continue
				}
				seenAlbums[key] = struct{}{}
				agg.Albums = append(agg.Albums, album)
			}
		case "playlist":
			for _, playlist := range outcome.playlists {
				playlist.Source = source
				key := playlistDedupKey(source, playlist.ID, playlist.Name)
				if _, duplicated := seenPlaylists[key]; duplicated {
					continue
				}
				seenPlaylists[key] = struct{}{}
				agg.Playlists = append(agg.Playlists, playlist)
			}
		default:
			for _, song := range outcome.songs {
				// Range value is a copy; force the authoritative source tag on
				// the merged copy without mutating the provider's slice.
				song.Source = source
				key := songDedupKey(source, song)
				if _, duplicated := seenSongs[key]; duplicated {
					continue
				}
				seenSongs[key] = struct{}{}
				agg.Songs = append(agg.Songs, song)
			}
		}
	}

	return agg
}

func collectSourceOutcome(searchType, keyword, source string) sourceOutcome {
	switch searchType {
	case "album":
		fn := GetAlbumSearchFunc(source)
		if fn == nil {
			return sourceOutcome{failure: fmt.Errorf("unsupported album search source: %s", source)}
		}
		results, err := fn(keyword)
		if err != nil {
			return sourceOutcome{failure: err}
		}
		return sourceOutcome{albums: results}
	case "playlist":
		fn := GetPlaylistSearchFunc(source)
		if fn == nil {
			return sourceOutcome{failure: fmt.Errorf("unsupported playlist search source: %s", source)}
		}
		results, err := fn(keyword)
		if err != nil {
			return sourceOutcome{failure: err}
		}
		return sourceOutcome{playlists: results}
	default:
		fn := GetSearchFunc(source)
		if fn == nil {
			return sourceOutcome{failure: fmt.Errorf("unsupported search source: %s", source)}
		}
		results, err := fn(keyword)
		if err != nil {
			return sourceOutcome{failure: err}
		}
		return sourceOutcome{songs: results}
	}
}

func songDedupKey(source string, song model.Song) string {
	if id := strings.TrimSpace(song.ID); id != "" {
		return "song\x00" + source + "\x00id\x00" + id
	}
	return "song\x00" + source + "\x00meta\x00" +
		strings.ToLower(strings.TrimSpace(song.Name)) + "\x00" +
		strings.ToLower(strings.TrimSpace(song.Artist)) + "\x00" +
		strings.ToLower(strings.TrimSpace(song.Album)) + "\x00" +
		fmt.Sprint(song.Duration)
}

func playlistDedupKey(source, id, name string) string {
	if trimmedID := strings.TrimSpace(id); trimmedID != "" {
		return "playlist\x00" + source + "\x00id\x00" + trimmedID
	}
	return "playlist\x00" + source + "\x00name\x00" + strings.ToLower(strings.TrimSpace(name))
}
