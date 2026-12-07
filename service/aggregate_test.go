package service

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guohuiyuan/music-lib/model"
	"github.com/guohuiyuan/music-lib/provider"
)

// ---------------------------------------------------------------------------
// Stub doubles used by the local acceptance verification.
// ---------------------------------------------------------------------------

type acceptanceSearchStub struct {
	calls    int32
	err      error
	songs    []model.Song
	delay    time.Duration
	mu       sync.Mutex
	keywords []string
}

func (s *acceptanceSearchStub) Search(keyword string) ([]model.Song, error) {
	atomic.AddInt32(&s.calls, 1)
	s.mu.Lock()
	s.keywords = append(s.keywords, keyword)
	s.mu.Unlock()
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	if s.err != nil {
		return nil, s.err
	}
	out := make([]model.Song, len(s.songs))
	copy(out, s.songs)
	return out, nil
}

type acceptancePlaylistSearchStub struct {
	playlists []model.Playlist
	err       error
}

func (s *acceptancePlaylistSearchStub) SearchPlaylist(_ string) ([]model.Playlist, error) {
	if s.err != nil {
		return nil, s.err
	}
	out := make([]model.Playlist, len(s.playlists))
	copy(out, s.playlists)
	return out, nil
}

type acceptanceAlbumSearchStub struct {
	albums []model.Playlist
	err    error
}

func (s *acceptanceAlbumSearchStub) SearchAlbum(_ string) ([]model.Playlist, error) {
	if s.err != nil {
		return nil, s.err
	}
	out := make([]model.Playlist, len(s.albums))
	copy(out, s.albums)
	return out, nil
}

// threadSafeQualityStub is a concurrency-safe AudioQualityProvider whose
// per-tier URL/error script drives fallback and mixed-tier scenarios.
type threadSafeQualityStub struct {
	mu        sync.Mutex
	urls      map[string]string
	errs      map[string]string
	calls     []string
	options   []model.AudioQualityOption
	callDelay time.Duration
}

func (s *threadSafeQualityStub) AvailableQualityOptions() ([]model.AudioQualityOption, error) {
	return append([]model.AudioQualityOption(nil), s.options...), nil
}

func (s *threadSafeQualityStub) GetDownloadURLWithQuality(_ *model.Song, quality string) (string, error) {
	s.mu.Lock()
	s.calls = append(s.calls, quality)
	delay := s.callDelay
	url := s.urls[quality]
	errMsg := s.errs[quality]
	s.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	if errMsg != "" {
		return "", errors.New(errMsg)
	}
	if url != "" {
		return url, nil
	}
	return "", fmt.Errorf("stub quality %s unavailable", quality)
}

func (s *threadSafeQualityStub) snapshotCalls() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.calls...)
}

var _ provider.AudioQualityProvider = (*threadSafeQualityStub)(nil)

func acceptanceQualityCatalog() []model.AudioQualityOption {
	return []model.AudioQualityOption{
		{Value: model.AudioQualityLossless, Label: "lossless", Format: "flac"},
		{Value: model.AudioQualityHigh, Label: "high", Format: "mp3", Bitrate: 320},
		{Value: model.AudioQualityStandard, Label: "standard", Format: "mp3", Bitrate: 128},
		{Value: model.AudioQualityLow, Label: "low", Format: "mp3", Bitrate: 64},
	}
}

func resetStubsForTest(t *testing.T) {
	t.Helper()
	ResetSourceStubs()
	t.Cleanup(ResetSourceStubs)
}

// ---------------------------------------------------------------------------
// Aggregation semantics (A1/A2/A7/A8 at the service layer).
// ---------------------------------------------------------------------------

func TestAggregateSearchPartialFailureCollectsReason(t *testing.T) {
	resetStubsForTest(t)
	okStub := &acceptanceSearchStub{songs: []model.Song{{ID: "ok-1", Name: "成功歌", Artist: "歌手"}}}
	badStub := &acceptanceSearchStub{err: errors.New("upstream timeout: context deadline exceeded")}
	RegisterSourceStub("ac_ok", SourceStub{Search: okStub.Search})
	RegisterSourceStub("ac_bad", SourceStub{Search: badStub.Search})

	agg := AggregateSearch("song", "验收", []string{"ac_ok", "ac_bad"})
	if len(agg.Songs) != 1 {
		t.Fatalf("songs = %d, want 1: %#v", len(agg.Songs), agg.Songs)
	}
	if agg.Songs[0].Source != "ac_ok" {
		t.Fatalf("song source = %q, want ac_ok", agg.Songs[0].Source)
	}
	if len(agg.Failures) != 1 {
		t.Fatalf("failures = %#v, want exactly 1", agg.Failures)
	}
	if agg.Failures[0].Source != "ac_bad" || !containsText(agg.Failures[0].Reason, "timeout") {
		t.Fatalf("failure = %#v, want ac_bad with timeout reason", agg.Failures[0])
	}
	if agg.AllFailed() || !agg.Partial() {
		t.Fatalf("flags allFailed=%v partial=%v, want partial only", agg.AllFailed(), agg.Partial())
	}
	if agg.SucceededSources != 1 {
		t.Fatalf("succeeded = %d, want 1", agg.SucceededSources)
	}
}

func TestAggregateSearchAllFailures(t *testing.T) {
	resetStubsForTest(t)
	RegisterSourceStub("ac_x", SourceStub{Search: (&acceptanceSearchStub{err: errors.New("boom-x")}).Search})
	RegisterSourceStub("ac_y", SourceStub{Search: (&acceptanceSearchStub{err: errors.New("boom-y")}).Search})

	agg := AggregateSearch("song", "验收", []string{"ac_x", "ac_y"})
	if len(agg.Songs) != 0 || len(agg.Failures) != 2 {
		t.Fatalf("unexpected agg: songs=%d failures=%#v", len(agg.Songs), agg.Failures)
	}
	if !agg.AllFailed() || agg.Partial() {
		t.Fatalf("flags allFailed=%v partial=%v, want all-failed", agg.AllFailed(), agg.Partial())
	}
	sources := map[string]string{}
	for _, f := range agg.Failures {
		sources[f.Source] = f.Reason
	}
	if sources["ac_x"] != "boom-x" || sources["ac_y"] != "boom-y" {
		t.Fatalf("failure reasons mismatch: %#v", sources)
	}
}

func TestAggregateSearchDedupAndSourceTagging(t *testing.T) {
	resetStubsForTest(t)
	// The good stub returns duplicates of the same source-scoped song and even
	// a wrong/empty Source tag; the aggregator must collapse duplicates and
	// force the authoritative source.
	wrongTagged := model.Song{ID: "dup-1", Name: "重复歌", Source: "totally-other"}
	okStub := &acceptanceSearchStub{songs: []model.Song{
		wrongTagged,
		{ID: "dup-1", Name: "重复歌", Source: ""},
		{ID: "dup-2", Name: "第二首", Source: "whatever"},
	}}
	// A second platform returns the same song ID but is a different source:
	// it must survive as a separate, correctly tagged entry.
	otherStub := &acceptanceSearchStub{songs: []model.Song{{ID: "dup-1", Name: "同名跨源", Source: ""}}}
	RegisterSourceStub("ac_main", SourceStub{Search: okStub.Search})
	RegisterSourceStub("ac_other", SourceStub{Search: otherStub.Search})

	agg := AggregateSearch("song", "x", []string{"ac_main", "ac_other"})
	if len(agg.Songs) != 3 {
		t.Fatalf("songs = %d, want 3 (2 from main deduped + 1 cross-source): %#v", len(agg.Songs), agg.Songs)
	}
	byKey := map[string]model.Song{}
	for _, song := range agg.Songs {
		byKey[song.Source+"/"+song.ID] = song
	}
	if _, ok := byKey["ac_main/dup-1"]; !ok {
		t.Error("missing ac_main/dup-1")
	}
	if _, ok := byKey["ac_main/dup-2"]; !ok {
		t.Error("missing ac_main/dup-2")
	}
	if _, ok := byKey["ac_other/dup-1"]; !ok {
		t.Error("missing ac_other/dup-1 (cross-source entry must not be deduped away)")
	}
	for _, song := range agg.Songs {
		if song.Source != "ac_main" && song.Source != "ac_other" {
			t.Errorf("song %s/%s has contaminated source %q", song.Source, song.ID, song.Source)
		}
	}
}

func TestAggregateSearchDeterministicOrderAcrossRuns(t *testing.T) {
	resetStubsForTest(t)
	for _, name := range []string{"s1", "s2", "s3"} {
		n := name
		stub := &acceptanceSearchStub{
			delay: time.Duration(10-len(n)) * time.Millisecond, // deliberately varied completion order
			songs: []model.Song{{ID: "id-" + n, Name: n}},
		}
		RegisterSourceStub(n, SourceStub{Search: stub.Search})
	}
	wantOrder := []string{"s1/id-s1", "s2/id-s2", "s3/id-s3"}
	for run := 0; run < 20; run++ {
		agg := AggregateSearch("song", "q", []string{"s1", "s2", "s3"})
		if len(agg.Songs) != 3 {
			t.Fatalf("run %d: songs = %d", run, len(agg.Songs))
		}
		for i, want := range wantOrder {
			got := agg.Songs[i].Source + "/" + agg.Songs[i].ID
			if got != want {
				t.Fatalf("run %d position %d = %q, want %q (order must follow request order)", run, i, got, want)
			}
		}
	}
}

func TestNormalizeSourceListDedupesAndTrims(t *testing.T) {
	got := NormalizeSourceList([]string{" Netease ", "qq", "netease", "", "QQ"})
	want := []string{"netease", "qq"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("NormalizeSourceList = %#v, want %#v", got, want)
	}
}

func TestAggregateSearchPlaylistAndAlbumTypes(t *testing.T) {
	resetStubsForTest(t)
	RegisterSourceStub("pl_ok", SourceStub{SearchPlaylist: (&acceptancePlaylistSearchStub{
		playlists: []model.Playlist{{ID: "pl-1", Name: "歌单"}},
	}).SearchPlaylist})
	RegisterSourceStub("al_ok", SourceStub{SearchAlbum: (&acceptanceAlbumSearchStub{
		albums: []model.Playlist{{ID: "al-1", Name: "专辑"}},
	}).SearchAlbum})

	plAgg := AggregateSearch("playlist", "q", []string{"pl_ok"})
	if len(plAgg.Playlists) != 1 || plAgg.Playlists[0].Source != "pl_ok" {
		t.Fatalf("playlist agg = %#v", plAgg.Playlists)
	}
	alAgg := AggregateSearch("album", "q", []string{"al_ok"})
	if len(alAgg.Albums) != 1 || alAgg.Albums[0].Source != "al_ok" {
		t.Fatalf("album agg = %#v", alAgg.Albums)
	}
}

func TestAggregateSearchUnknownSourceIsFailure(t *testing.T) {
	resetStubsForTest(t)
	agg := AggregateSearch("song", "q", []string{"does-not-exist"})
	if !agg.AllFailed() || len(agg.Failures) != 1 {
		t.Fatalf("agg = %#v", agg)
	}
	if !containsText(agg.Failures[0].Reason, "unsupported search source") {
		t.Fatalf("reason = %q", agg.Failures[0].Reason)
	}
}

// ---------------------------------------------------------------------------
// Quality resolution provenance and concurrency isolation (A4/A5/A6).
// ---------------------------------------------------------------------------

func TestResolveDownloadURLReportsDegradationProvenance(t *testing.T) {
	resetStubsForTest(t)
	q := &threadSafeQualityStub{
		urls:    map[string]string{"low": "https://stub.example/low.mp3"},
		options: acceptanceQualityCatalog(),
	}
	RegisterSourceStub("acq", SourceStub{QualityOptions: q.options, QualityProvider: q})

	resolved, err := ResolveDownloadURL("acq", &model.Song{Source: "acq", ID: "1"}, "high")
	if err != nil {
		t.Fatalf("ResolveDownloadURL error = %v", err)
	}
	if resolved.Quality != "low" {
		t.Fatalf("actual quality = %q, want low", resolved.Quality)
	}
	if resolved.RequestedQuality != "high" || resolved.FallbackFrom != "high" || !resolved.Degraded {
		t.Fatalf("provenance = %+v, want requested high degraded from high to low", resolved)
	}
	if resolved.URL != "https://stub.example/low.mp3" {
		t.Fatalf("url = %q", resolved.URL)
	}
	calls := q.snapshotCalls()
	if len(calls) != 3 || calls[0] != "high" || calls[1] != "standard" || calls[2] != "low" {
		t.Fatalf("fallback calls = %#v, want [high standard low]", calls)
	}
}

func TestResolveDownloadURLNoDegradationWhenRequestedTierSucceeds(t *testing.T) {
	resetStubsForTest(t)
	q := &threadSafeQualityStub{
		urls:    map[string]string{"lossless": "https://stub.example/lossless.flac"},
		options: acceptanceQualityCatalog(),
	}
	RegisterSourceStub("acq", SourceStub{QualityOptions: q.options, QualityProvider: q})

	resolved, err := ResolveDownloadURL("acq", &model.Song{Source: "acq", ID: "1"}, "lossless")
	if err != nil {
		t.Fatalf("error = %v", err)
	}
	if resolved.Quality != "lossless" || resolved.RequestedQuality != "lossless" || resolved.Degraded || resolved.FallbackFrom != "" {
		t.Fatalf("resolution = %+v, want exact lossless match", resolved)
	}
}

func TestResolveDownloadURLRejectsCatalogUnknownTier(t *testing.T) {
	resetStubsForTest(t)
	q := &threadSafeQualityStub{options: acceptanceQualityCatalog()}
	RegisterSourceStub("acq", SourceStub{QualityOptions: q.options, QualityProvider: q})

	_, err := ResolveDownloadURL("acq", &model.Song{Source: "acq", ID: "1"}, "master")
	if err == nil || !containsText(err.Error(), "not supported by source acq") {
		t.Fatalf("err = %v, want catalog rejection", err)
	}
	_, err = ResolveDownloadURL("acq", &model.Song{Source: "acq", ID: "1"}, "eight-track")
	if err == nil || !containsText(err.Error(), "unsupported audio quality") {
		t.Fatalf("err = %v, want normalization rejection", err)
	}
}

// TestConcurrentQualityResolutionsNoCrossContamination fires many resolutions
// for mixed tiers against one shared stub provider and verifies each result
// carries its own requested/actual pairing. Run with -race.
func TestConcurrentQualityResolutionsNoCrossContamination(t *testing.T) {
	resetStubsForTest(t)
	q := &threadSafeQualityStub{
		urls: map[string]string{
			"lossless": "https://stub.example/lossless.flac",
			"standard": "https://stub.example/standard.mp3",
			"low":      "https://stub.example/low.mp3",
		},
		errs:      map[string]string{"high": "high tier unavailable for this song"},
		options:   acceptanceQualityCatalog(),
		callDelay: 2 * time.Millisecond,
	}
	RegisterSourceStub("acq", SourceStub{QualityOptions: q.options, QualityProvider: q})

	type expectation struct {
		requested string
		actual    string
		degraded  bool
		urlToken  string
	}
	cases := []expectation{
		{requested: "lossless", actual: "lossless", degraded: false, urlToken: "lossless"},
		{requested: "high", actual: "standard", degraded: true, urlToken: "standard"},
		{requested: "standard", actual: "standard", degraded: false, urlToken: "standard"},
		{requested: "low", actual: "low", degraded: false, urlToken: "low"},
		{requested: "high", actual: "standard", degraded: true, urlToken: "standard"},
	}

	const perCase = 12
	var wg sync.WaitGroup
	var mu sync.Mutex
	failures := make([]string, 0)
	for _, tc := range cases {
		for i := 0; i < perCase; i++ {
			wg.Add(1)
			go func(tc expectation, iteration int) {
				defer wg.Done()
				resolved, err := ResolveDownloadURL("acq", &model.Song{Source: "acq", ID: fmt.Sprintf("song-%d-%s", iteration, tc.requested)}, tc.requested)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					failures = append(failures, fmt.Sprintf("req=%s iter=%d: unexpected err %v", tc.requested, iteration, err))
					return
				}
				if resolved.Quality != tc.actual {
					failures = append(failures, fmt.Sprintf("req=%s iter=%d: actual=%q want %q", tc.requested, iteration, resolved.Quality, tc.actual))
				}
				if resolved.RequestedQuality != tc.requested {
					failures = append(failures, fmt.Sprintf("req=%s iter=%d: requested echoed %q", tc.requested, iteration, resolved.RequestedQuality))
				}
				if resolved.Degraded != tc.degraded {
					failures = append(failures, fmt.Sprintf("req=%s iter=%d: degraded=%v want %v", tc.requested, iteration, resolved.Degraded, tc.degraded))
				}
				if !containsText(resolved.URL, tc.urlToken) {
					failures = append(failures, fmt.Sprintf("req=%s iter=%d: url %q does not match actual tier token %q", tc.requested, iteration, resolved.URL, tc.urlToken))
				}
			}(tc, i)
		}
	}
	wg.Wait()
	if len(failures) > 0 {
		t.Fatalf("cross-contamination/assertion failures:\n  %s", joinLines(failures))
	}
}

func containsText(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

func joinLines(lines []string) string {
	out := ""
	for i, line := range lines {
		if i > 0 {
			out += "\n  "
		}
		out += line
	}
	return out
}
