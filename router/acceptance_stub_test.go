package router

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/guohuiyuan/go-music-api/service"
	"github.com/guohuiyuan/music-lib/model"
)

// This file is the local platform-stub acceptance verification for the task:
//   A1 partial search failure -> 200 + results + failure list with reasons
//   A2 all platforms fail      -> non-success envelope, all failures visible
//   A3 /music/search vs /api/v1/music/search parity
//   A4 concurrent mixed quality resolutions -> per-request body/header agreement
//   A5 degradation -> body quality == X-Audio-Quality and requested tier visible
//   A6 unsupported catalog tier -> error, never silent downgrade
//   A7 all-success response keeps songs/playlists/albums structure
//   A8 failure platform info is in the response body (not only logs)
//
// All platform doubles are in-memory stubs registered through the service
// registry; the real gin router and handlers are exercised end to end.

// ---------------------------------------------------------------------------
// HTTP-layer stub doubles (thread-safe).
// ---------------------------------------------------------------------------

type acceptanceHTTPSearchStub struct {
	mu    sync.Mutex
	songs []model.Song
	err   error
	delay time.Duration
}

func (s *acceptanceHTTPSearchStub) Search(_ string) ([]model.Song, error) {
	if s.delay > 0 {
		time.Sleep(s.delay)
	}
	if s.err != nil {
		return nil, s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]model.Song, len(s.songs))
	copy(out, s.songs)
	return out, nil
}

type acceptanceHTTPPlaylistStub struct {
	playlists []model.Playlist
	err       error
}

func (s *acceptanceHTTPPlaylistStub) SearchPlaylist(_ string) ([]model.Playlist, error) {
	if s.err != nil {
		return nil, s.err
	}
	out := make([]model.Playlist, len(s.playlists))
	copy(out, s.playlists)
	return out, nil
}

type acceptanceHTTPAlbumStub struct {
	albums []model.Playlist
	err    error
}

func (s *acceptanceHTTPAlbumStub) SearchAlbum(_ string) ([]model.Playlist, error) {
	if s.err != nil {
		return nil, s.err
	}
	out := make([]model.Playlist, len(s.albums))
	copy(out, s.albums)
	return out, nil
}

type acceptanceHTTPQualityStub struct {
	mu        sync.Mutex
	urls      map[string]string
	errs      map[string]string
	calls     []string
	options   []model.AudioQualityOption
	callDelay time.Duration
}

func (s *acceptanceHTTPQualityStub) AvailableQualityOptions() ([]model.AudioQualityOption, error) {
	return append([]model.AudioQualityOption(nil), s.options...), nil
}

func (s *acceptanceHTTPQualityStub) GetDownloadURLWithQuality(_ *model.Song, quality string) (string, error) {
	s.mu.Lock()
	s.calls = append(s.calls, quality)
	delay := s.callDelay
	u := s.urls[quality]
	msg := s.errs[quality]
	s.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	if msg != "" {
		return "", errors.New(msg)
	}
	if u != "" {
		return u, nil
	}
	return "", fmt.Errorf("stub quality %s unavailable", quality)
}

func acceptanceHTTPQualityCatalog() []model.AudioQualityOption {
	return []model.AudioQualityOption{
		{Value: model.AudioQualityLossless, Label: "lossless", Format: "flac"},
		{Value: model.AudioQualityHigh, Label: "high", Format: "mp3", Bitrate: 320},
		{Value: model.AudioQualityStandard, Label: "standard", Format: "mp3", Bitrate: 128},
		{Value: model.AudioQualityLow, Label: "low", Format: "mp3", Bitrate: 64},
	}
}

func registerAcceptanceStubs(t *testing.T, stubs map[string]service.SourceStub) *gin.Engine {
	t.Helper()
	service.ResetSourceStubs()
	t.Cleanup(service.ResetSourceStubs)
	for name, stub := range stubs {
		service.RegisterSourceStub(name, stub)
	}
	gin.SetMode(gin.TestMode)
	return SetupRouter()
}

func acceptanceRequest(t *testing.T, r *gin.Engine, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	r.ServeHTTP(rec, req)
	return rec
}

// ---------------------------------------------------------------------------
// Response shapes.
// ---------------------------------------------------------------------------

type acceptanceSearchEnvelope struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
	Data struct {
		Type             string                  `json:"type"`
		Songs            []model.Song            `json:"songs"`
		Playlists        []model.Playlist        `json:"playlists"`
		Albums           []model.Playlist        `json:"albums"`
		Failures         []service.SourceFailure `json:"failures"`
		FailedSources    []string                `json:"failed_sources"`
		Partial          bool                    `json:"partial"`
		AllFailed        bool                    `json:"all_failed"`
		TotalSources     int                     `json:"total_sources"`
		SucceededSources int                     `json:"succeeded_sources"`
	} `json:"data"`
}

type acceptanceQualityEnvelope struct {
	Code int    `json:"code"`
	Msg  string `json:"msg"`
	Data struct {
		URL              string   `json:"url"`
		Quality          string   `json:"quality"`
		RequestedQuality string   `json:"requested_quality"`
		FallbackFrom     string   `json:"fallback_from"`
		Degraded         bool     `json:"degraded"`
		Attempted        []string `json:"attempted_qualities"`
		Ext              string   `json:"ext"`
	} `json:"data"`
}

func decodeAcceptanceSearch(t *testing.T, body []byte) acceptanceSearchEnvelope {
	t.Helper()
	var env acceptanceSearchEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("decode search response %q: %v", string(body), err)
	}
	return env
}

func decodeAcceptanceQuality(t *testing.T, body []byte) acceptanceQualityEnvelope {
	t.Helper()
	var env acceptanceQualityEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("decode quality response %q: %v", string(body), err)
	}
	return env
}

// ---------------------------------------------------------------------------
// A1 + A8: partial failure keeps results and exposes every failed platform with
// its reason in the response body.
// ---------------------------------------------------------------------------

func TestAcceptanceA1_PartialFailureVisibility(t *testing.T) {
	ok := &acceptanceHTTPSearchStub{songs: []model.Song{
		{ID: "a1-ok-1", Name: "A1 成功歌曲", Artist: "桩歌手", Duration: 180},
	}}
	bad := &acceptanceHTTPSearchStub{err: errors.New("a1_bad upstream: dial tcp 127.0.0.1:9: i/o timeout")}
	r := registerAcceptanceStubs(t, map[string]service.SourceStub{
		"a1_ok":  {Search: ok.Search},
		"a1_bad": {Search: bad.Search},
	})

	rec := acceptanceRequest(t, r, "/api/v1/music/search?q=A1验收&sources=a1_ok&sources=a1_bad")
	if rec.Code != http.StatusOK {
		t.Fatalf("HTTP status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.Bytes()
	env := decodeAcceptanceSearch(t, body)
	if env.Code != http.StatusOK {
		t.Fatalf("envelope code = %d, want 200", env.Code)
	}
	if len(env.Data.Songs) != 1 || env.Data.Songs[0].ID != "a1-ok-1" {
		t.Fatalf("songs = %#v, want the successful platform's song", env.Data.Songs)
	}
	if env.Data.Songs[0].Source != "a1_ok" {
		t.Fatalf("song source = %q, want a1_ok (no source cross-talk)", env.Data.Songs[0].Source)
	}
	if len(env.Data.Failures) != 1 {
		t.Fatalf("failures = %#v, want one", env.Data.Failures)
	}
	failure := env.Data.Failures[0]
	if failure.Source != "a1_bad" || !strings.Contains(failure.Reason, "i/o timeout") {
		t.Fatalf("failure = %#v, want a1_bad with timeout reason", failure)
	}
	if !env.Data.Partial || env.Data.AllFailed {
		t.Fatalf("flags partial=%v all_failed=%v, want partial", env.Data.Partial, env.Data.AllFailed)
	}
	if env.Data.TotalSources != 2 || env.Data.SucceededSources != 1 {
		t.Fatalf("counts total=%d succeeded=%d", env.Data.TotalSources, env.Data.SucceededSources)
	}
	if !reflect.DeepEqual(env.Data.FailedSources, []string{"a1_bad"}) {
		t.Fatalf("failed_sources = %#v", env.Data.FailedSources)
	}

	// A8: the failure platform and reason must be present in the raw body,
	// not just in server logs.
	raw := string(body)
	if !strings.Contains(raw, `"source":"a1_bad"`) || !strings.Contains(raw, "i/o timeout") {
		t.Fatalf("response body does not carry failure details: %s", raw)
	}
}

// ---------------------------------------------------------------------------
// A2: every platform failing must not look like success.
// ---------------------------------------------------------------------------

func TestAcceptanceA2_AllPlatformsFailNotSuccess(t *testing.T) {
	r := registerAcceptanceStubs(t, map[string]service.SourceStub{
		"a2_x": {Search: (&acceptanceHTTPSearchStub{err: errors.New("a2_x failure: 500 internal")}).Search},
		"a2_y": {Search: (&acceptanceHTTPSearchStub{err: errors.New("a2_y failure: timeout")}).Search},
	})

	rec := acceptanceRequest(t, r, "/api/v1/music/search?q=A2&sources=a2_x&sources=a2_y")
	if rec.Code == http.StatusOK {
		t.Fatalf("all-failed request returned 200; body=%s", rec.Body.String())
	}
	env := decodeAcceptanceSearch(t, rec.Body.Bytes())
	if env.Code == http.StatusOK {
		t.Fatalf("envelope code must not be 200 on total failure, got %d", env.Code)
	}
	if !env.Data.AllFailed || env.Data.Partial {
		t.Fatalf("flags = partial:%v all_failed:%v, want all_failed", env.Data.Partial, env.Data.AllFailed)
	}
	if len(env.Data.Failures) != 2 {
		t.Fatalf("failures = %#v, want both platforms", env.Data.Failures)
	}
	seen := map[string]string{}
	for _, f := range env.Data.Failures {
		seen[f.Source] = f.Reason
	}
	if seen["a2_x"] == "" || seen["a2_y"] == "" {
		t.Fatalf("missing failure reasons: %#v", seen)
	}
	raw := rec.Body.String()
	if !strings.Contains(raw, "a2_x") || !strings.Contains(raw, "a2_y") ||
		!strings.Contains(raw, "500 internal") || !strings.Contains(raw, "timeout") {
		t.Fatalf("all-failure body must expose every platform and reason: %s", raw)
	}
}

// ---------------------------------------------------------------------------
// A3: the compatibility route and the standard route expose identical failure
// visibility for the same stub configuration.
// ---------------------------------------------------------------------------

func TestAcceptanceA3_CompatAndStandardRouteParity(t *testing.T) {
	r := registerAcceptanceStubs(t, map[string]service.SourceStub{
		"a3_ok":  {Search: (&acceptanceHTTPSearchStub{songs: []model.Song{{ID: "a3-song", Name: "A3", Source: ""}}}).Search},
		"a3_bad": {Search: (&acceptanceHTTPSearchStub{err: errors.New("a3-boom")}).Search},
	})
	pathSuffix := "?q=A3对照&sources=a3_ok&sources=a3_bad"

	standard := acceptanceRequest(t, r, "/api/v1/music/search"+pathSuffix)
	compat := acceptanceRequest(t, r, "/music/search"+pathSuffix)

	if standard.Code != http.StatusOK || compat.Code != http.StatusOK {
		t.Fatalf("status standard=%d compat=%d", standard.Code, compat.Code)
	}
	stdEnv := decodeAcceptanceSearch(t, standard.Body.Bytes())
	cmpEnv := decodeAcceptanceSearch(t, compat.Body.Bytes())

	if !reflect.DeepEqual(stdEnv.Data.FailedSources, cmpEnv.Data.FailedSources) {
		t.Fatalf("failed sources differ: standard=%v compat=%v", stdEnv.Data.FailedSources, cmpEnv.Data.FailedSources)
	}
	if !reflect.DeepEqual(stdEnv.Data.Failures, cmpEnv.Data.Failures) {
		t.Fatalf("failure details differ:\nstandard=%#v\ncompat=%#v", stdEnv.Data.Failures, cmpEnv.Data.Failures)
	}
	if !reflect.DeepEqual(stdEnv.Data.Songs, cmpEnv.Data.Songs) {
		t.Fatalf("result lists differ:\nstandard=%#v\ncompat=%#v", stdEnv.Data.Songs, cmpEnv.Data.Songs)
	}
	if !reflect.DeepEqual(stdEnv, cmpEnv) {
		t.Fatalf("full envelopes differ:\nstandard=%#v\ncompat=%#v", stdEnv, cmpEnv)
	}
	// Both raw bodies must name the same failed platform set.
	for _, body := range [][]byte{standard.Body.Bytes(), compat.Body.Bytes()} {
		raw := string(body)
		if !strings.Contains(raw, `"source":"a3_bad"`) || !strings.Contains(raw, "a3-boom") {
			t.Fatalf("route body missing shared failure visibility: %s", raw)
		}
	}
}

// ---------------------------------------------------------------------------
// A7: all-success search keeps the legacy songs/playlists/albums structure.
// ---------------------------------------------------------------------------

func TestAcceptanceA7_SuccessResponseShapeUnchanged(t *testing.T) {
	r := registerAcceptanceStubs(t, map[string]service.SourceStub{
		"a7_one": {Search: (&acceptanceHTTPSearchStub{songs: []model.Song{{ID: "a7-1", Name: "第一首"}}}).Search},
		"a7_two": {Search: (&acceptanceHTTPSearchStub{songs: []model.Song{{ID: "a7-2", Name: "第二首"}}}).Search},
		"a7_pl":  {SearchPlaylist: (&acceptanceHTTPPlaylistStub{playlists: []model.Playlist{{ID: "pl-7", Name: "歌单7"}}}).SearchPlaylist},
		"a7_al":  {SearchAlbum: (&acceptanceHTTPAlbumStub{albums: []model.Playlist{{ID: "al-7", Name: "专辑7"}}}).SearchAlbum},
	})

	// Song search: legacy keys present with arrays, plus the new fields.
	rec := acceptanceRequest(t, r, "/api/v1/music/search?q=A7&sources=a7_one&sources=a7_two")
	if rec.Code != 200 {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	raw := rec.Body.String()
	for _, key := range []string{`"songs"`, `"playlists"`, `"albums"`, `"type":"song"`} {
		if !strings.Contains(raw, key) {
			t.Errorf("success body missing legacy key %s: %s", key, raw)
		}
	}
	if !strings.Contains(raw, `"failures":[]`) {
		t.Errorf("all-success body should contain an empty failures array: %s", raw)
	}
	env := decodeAcceptanceSearch(t, rec.Body.Bytes())
	if len(env.Data.Songs) != 2 {
		t.Fatalf("songs=%d want 2", len(env.Data.Songs))
	}
	for _, song := range env.Data.Songs {
		if song.Source != "a7_one" && song.Source != "a7_two" {
			t.Fatalf("unexpected source tag %q", song.Source)
		}
	}
	if env.Data.Partial || env.Data.AllFailed || len(env.Data.Failures) != 0 {
		t.Fatalf("all-success flags wrong: %+v", env.Data)
	}

	// Playlist and album types preserve their respective legacy arrays.
	plRec := acceptanceRequest(t, r, "/api/v1/music/search?q=A7&type=playlist&sources=a7_pl")
	plEnv := decodeAcceptanceSearch(t, plRec.Body.Bytes())
	if plRec.Code != 200 || len(plEnv.Data.Playlists) != 1 || plEnv.Data.Playlists[0].Source != "a7_pl" {
		t.Fatalf("playlist response wrong: status=%d env=%#v body=%s", plRec.Code, plEnv.Data, plRec.Body.String())
	}
	alRec := acceptanceRequest(t, r, "/api/v1/music/search?q=A7&type=album&sources=a7_al")
	alEnv := decodeAcceptanceSearch(t, alRec.Body.Bytes())
	if alRec.Code != 200 || len(alEnv.Data.Albums) != 1 || alEnv.Data.Albums[0].Source != "a7_al" {
		t.Fatalf("album response wrong: status=%d env=%#v body=%s", alRec.Code, alEnv.Data, alRec.Body.String())
	}

	// Compatibility route carries the same legacy shape.
	cmpRec := acceptanceRequest(t, r, "/music/search?q=A7&sources=a7_one")
	if cmpRec.Code != 200 || !strings.Contains(cmpRec.Body.String(), `"songs"`) {
		t.Fatalf("compat success shape wrong: status=%d body=%s", cmpRec.Code, cmpRec.Body.String())
	}
}

// ---------------------------------------------------------------------------
// A8: failure platform information is in the response body, never only logs.
// ---------------------------------------------------------------------------

func TestAcceptanceA8_FailureDetailsInResponseBody(t *testing.T) {
	r := registerAcceptanceStubs(t, map[string]service.SourceStub{
		"a8_ok":  {Search: (&acceptanceHTTPSearchStub{songs: []model.Song{{ID: "a8-ok", Name: "A8"}}}).Search},
		"a8_bad": {Search: (&acceptanceHTTPSearchStub{err: errors.New("a8 reason: platform returned 503")}).Search},
	})

	rec := acceptanceRequest(t, r, "/music/search?q=A8&sources=a8_ok&sources=a8_bad")
	body := rec.Body.String()
	if rec.Code != http.StatusOK {
		t.Fatalf("partial failure should still be 200, got %d body=%s", rec.Code, body)
	}
	for _, want := range []string{`"failures"`, `"source":"a8_bad"`, "a8 reason: platform returned 503", `"failed_sources":["a8_bad"]`} {
		if !strings.Contains(body, want) {
			t.Errorf("A8: response body missing %q\nbody=%s", want, body)
		}
	}
	// The successful platform's data must still be present alongside it.
	if !strings.Contains(body, `"id":"a8-ok"`) || !strings.Contains(body, `"source":"a8_ok"`) {
		t.Errorf("A8: successful results missing from body: %s", body)
	}
}

// ---------------------------------------------------------------------------
// A5: degradation is visible in both the body and X-Audio-Quality, and the
// requested tier is identifiable.
// ---------------------------------------------------------------------------

func TestAcceptanceA5_DegradationBodyAndHeaderAgree(t *testing.T) {
	q := &acceptanceHTTPQualityStub{
		urls:    map[string]string{"low": "https://stub-a5.example/a5-low.mp3"},
		options: acceptanceHTTPQualityCatalog(),
	}
	r := registerAcceptanceStubs(t, map[string]service.SourceStub{
		"a5q": {QualityOptions: q.options, QualityProvider: q},
	})

	rec := acceptanceRequest(t, r, "/api/v1/music/url?id=a5-song&source=a5q&quality=high")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	headerQuality := rec.Header().Get("X-Audio-Quality")
	headerRequested := rec.Header().Get("X-Audio-Quality-Requested")
	headerDegraded := rec.Header().Get("X-Audio-Quality-Degraded")

	env := decodeAcceptanceQuality(t, rec.Body.Bytes())
	if env.Data.Quality != "low" {
		t.Fatalf("body quality = %q, want degraded actual low", env.Data.Quality)
	}
	if headerQuality != env.Data.Quality {
		t.Fatalf("X-Audio-Quality header = %q but body quality = %q (must agree)", headerQuality, env.Data.Quality)
	}
	if env.Data.RequestedQuality != "high" || env.Data.FallbackFrom != "high" || !env.Data.Degraded {
		t.Fatalf("degradation provenance missing: %+v", env.Data)
	}
	if headerRequested != "high" || headerDegraded != "true" {
		t.Fatalf("quality headers requested=%q degraded=%q", headerRequested, headerDegraded)
	}
	if len(env.Data.Attempted) == 0 || env.Data.Attempted[0] != "high" || env.Data.Attempted[len(env.Data.Attempted)-1] != "low" {
		t.Fatalf("attempted ladder = %#v, want high ... low", env.Data.Attempted)
	}
}

// ---------------------------------------------------------------------------
// A6: requesting a tier absent from the platform catalog errors instead of
// silently degrading.
// ---------------------------------------------------------------------------

func TestAcceptanceA6_UnsupportedTierErrors(t *testing.T) {
	q := &acceptanceHTTPQualityStub{options: acceptanceHTTPQualityCatalog()}
	r := registerAcceptanceStubs(t, map[string]service.SourceStub{
		"a6q": {QualityOptions: q.options, QualityProvider: q},
	})

	for _, quality := range []string{"master", "eight-track"} {
		rec := acceptanceRequest(t, r, fmt.Sprintf("/api/v1/music/url?id=a6&source=a6q&quality=%s", quality))
		if rec.Code < 400 {
			t.Fatalf("quality=%s: status = %d, want error; body=%s", quality, rec.Code, rec.Body.String())
		}
		env := decodeAcceptanceQuality(t, rec.Body.Bytes())
		if env.Code == 200 {
			t.Fatalf("quality=%s: envelope reports success: %s", quality, rec.Body.String())
		}
		msg := rec.Body.String()
		switch quality {
		case "master":
			if !strings.Contains(msg, "not supported by source a6q") {
				t.Fatalf("quality=%s: error should name the catalog rejection: %s", quality, msg)
			}
		case "eight-track":
			if !strings.Contains(msg, "unsupported audio quality") {
				t.Fatalf("quality=%s: error should be the normalization rejection: %s", quality, msg)
			}
		}
		if rec.Header().Get("X-Audio-Quality") != "" {
			t.Fatalf("quality=%s: error response must not carry a success X-Audio-Quality header", quality)
		}
	}
}

// ---------------------------------------------------------------------------
// A4: concurrent requests for mixed tiers must each get their own result and
// matching header; nothing may cross-wire. The test is run under -race.
// ---------------------------------------------------------------------------

func TestAcceptanceA4_ConcurrentMixedQualities(t *testing.T) {
	q := &acceptanceHTTPQualityStub{
		urls: map[string]string{
			"lossless": "https://stub-a4.example/lossless.flac",
			"standard": "https://stub-a4.example/standard.mp3",
			"low":      "https://stub-a4.example/low.mp3",
		},
		errs:      map[string]string{"high": "a4 high unavailable"},
		options:   acceptanceHTTPQualityCatalog(),
		callDelay: 2 * time.Millisecond,
	}
	r := registerAcceptanceStubs(t, map[string]service.SourceStub{
		"a4q": {QualityOptions: q.options, QualityProvider: q},
	})
	server := httptest.NewServer(r)
	defer server.Close()
	client := &http.Client{Timeout: 15 * time.Second}

	type expectation struct {
		quality       string
		wantActual    string
		wantDegraded  bool
		wantURLToken  string
		wantHeaderDeg string
	}
	cases := []expectation{
		{quality: "lossless", wantActual: "lossless", wantDegraded: false, wantURLToken: "lossless", wantHeaderDeg: "false"},
		{quality: "high", wantActual: "standard", wantDegraded: true, wantURLToken: "standard", wantHeaderDeg: "true"},
		{quality: "standard", wantActual: "standard", wantDegraded: false, wantURLToken: "standard", wantHeaderDeg: "false"},
		{quality: "low", wantActual: "low", wantDegraded: false, wantURLToken: "low", wantHeaderDeg: "false"},
		{quality: "high", wantActual: "standard", wantDegraded: true, wantURLToken: "standard", wantHeaderDeg: "true"},
	}

	const perCase = 12
	var wg sync.WaitGroup
	var mu sync.Mutex
	var problems []string
	for _, tc := range cases {
		for i := 0; i < perCase; i++ {
			wg.Add(1)
			go func(tc expectation, iteration int) {
				defer wg.Done()
				path := fmt.Sprintf("%s/api/v1/music/url?id=a4-%d&source=a4q&quality=%s",
					server.URL, iteration, tc.quality)
				resp, err := client.Get(path)
				if err != nil {
					mu.Lock()
					problems = append(problems, fmt.Sprintf("q=%s iter=%d request error: %v", tc.quality, iteration, err))
					mu.Unlock()
					return
				}
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()

				headerQuality := resp.Header.Get("X-Audio-Quality")
				headerRequested := resp.Header.Get("X-Audio-Quality-Requested")
				headerDegraded := resp.Header.Get("X-Audio-Quality-Degraded")
				env := decodeAcceptanceQuality(t, body)

				mu.Lock()
				defer mu.Unlock()
				if resp.StatusCode != http.StatusOK {
					problems = append(problems, fmt.Sprintf("q=%s iter=%d status=%d body=%s", tc.quality, iteration, resp.StatusCode, body))
					return
				}
				if headerQuality != tc.wantActual {
					problems = append(problems, fmt.Sprintf("q=%s iter=%d header X-Audio-Quality=%q want %q", tc.quality, iteration, headerQuality, tc.wantActual))
				}
				if env.Data.Quality != tc.wantActual || env.Data.Quality != headerQuality {
					problems = append(problems, fmt.Sprintf("q=%s iter=%d body quality=%q header=%q want %q", tc.quality, iteration, env.Data.Quality, headerQuality, tc.wantActual))
				}
				if env.Data.RequestedQuality != tc.quality || headerRequested != tc.quality {
					problems = append(problems, fmt.Sprintf("q=%s iter=%d requested body=%q header=%q", tc.quality, iteration, env.Data.RequestedQuality, headerRequested))
				}
				if env.Data.Degraded != tc.wantDegraded || headerDegraded != tc.wantHeaderDeg {
					problems = append(problems, fmt.Sprintf("q=%s iter=%d degraded body=%v header=%q want %v/%s", tc.quality, iteration, env.Data.Degraded, headerDegraded, tc.wantDegraded, tc.wantHeaderDeg))
				}
				if !strings.Contains(env.Data.URL, tc.wantURLToken) {
					problems = append(problems, fmt.Sprintf("q=%s iter=%d url=%q does not match tier %q", tc.quality, iteration, env.Data.URL, tc.wantURLToken))
				}
			}(tc, i)
		}
	}
	wg.Wait()
	if len(problems) > 0 {
		t.Fatalf("concurrent mixed-quality responses were polluted or inconsistent:\n  %s", strings.Join(problems, "\n  "))
	}
}

// ---------------------------------------------------------------------------
// Bonus end-to-end checks: the binary stream endpoint also exposes the
// agreed header under degradation, and /music/inspect carries the same metadata.
// ---------------------------------------------------------------------------

func TestAcceptance_StreamAndInspectQualityHeaders(t *testing.T) {
	audioBytes := []byte("FAKE-AUDIO-BYTES-FOR-STUB-PLATFORM-0123456789")
	audioServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if strings.Contains(req.URL.Path, "range") {
			w.Header().Set("Content-Range", "bytes 0-1/"+fmt.Sprint(len(audioBytes)))
			w.Header().Set("Content-Type", "audio/mpeg")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(audioBytes[:2])
			return
		}
		w.Header().Set("Content-Type", "audio/mpeg")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(audioBytes)
	}))
	defer audioServer.Close()

	q := &acceptanceHTTPQualityStub{
		urls:    map[string]string{"low": audioServer.URL + "/audio-low.mp3"},
		options: acceptanceHTTPQualityCatalog(),
	}
	r := registerAcceptanceStubs(t, map[string]service.SourceStub{
		"ststream": {QualityOptions: q.options, QualityProvider: q},
	})

	// Stream: high requested -> only low available -> degraded headers + bytes.
	streamRec := acceptanceRequest(t, r, "/api/v1/music/stream?id=s1&source=ststream&name=桩歌&artist=桩手&quality=high")
	if streamRec.Code != http.StatusOK {
		t.Fatalf("stream status=%d body=%s", streamRec.Code, streamRec.Body.String())
	}
	if got := streamRec.Header().Get("X-Audio-Quality"); got != "low" {
		t.Fatalf("stream X-Audio-Quality=%q want low", got)
	}
	if got := streamRec.Header().Get("X-Audio-Quality-Requested"); got != "high" {
		t.Fatalf("stream X-Audio-Quality-Requested=%q want high", got)
	}
	if got := streamRec.Header().Get("X-Audio-Quality-Degraded"); got != "true" {
		t.Fatalf("stream degraded header=%q want true", got)
	}
	if !reflect.DeepEqual(streamRec.Body.Bytes(), audioBytes) {
		t.Fatalf("stream body = %d bytes, want the stub audio bytes", streamRec.Body.Len())
	}

	// Inspect: probes the stub URL with a Range request and reports the same
	// actual tier in body and header.
	inspectRec := acceptanceRequest(t, r, "/api/v1/music/inspect?id=s1&source=ststream&duration=10&quality=high")
	if inspectRec.Code != http.StatusOK {
		t.Fatalf("inspect status=%d body=%s", inspectRec.Code, inspectRec.Body.String())
	}
	if got := inspectRec.Header().Get("X-Audio-Quality"); got != "low" {
		t.Fatalf("inspect X-Audio-Quality=%q want low", got)
	}
	var inspect struct {
		Valid            bool   `json:"valid"`
		Quality          string `json:"quality"`
		RequestedQuality string `json:"requested_quality"`
		Degraded         bool   `json:"degraded"`
	}
	if err := json.Unmarshal(inspectRec.Body.Bytes(), &inspect); err != nil {
		t.Fatalf("decode inspect: %v body=%s", err, inspectRec.Body.String())
	}
	if !inspect.Valid || inspect.Quality != "low" || inspect.RequestedQuality != "high" || !inspect.Degraded {
		t.Fatalf("inspect payload wrong: %+v body=%s", inspect, inspectRec.Body.String())
	}
}
