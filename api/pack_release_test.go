// SPDX-License-Identifier: GPL-3.0-or-later

package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/scribe-org/scribe-server/internal/packrelease"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setupPackReleaseRouter wires the real setupStaticFiles routing (including
// the /packs/*filepath classification and traversal guards) to a release
// store that the test keeps a reference to, so switches can be committed
// against the live router.
func setupPackReleaseRouter(t *testing.T) (*gin.Engine, *packrelease.Store) {
	t.Helper()

	previousMode := gin.Mode()
	gin.SetMode(gin.TestMode)
	t.Cleanup(func() { gin.SetMode(previousMode) })

	packsRoot := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(packsRoot, "sqlite"), 0o700))
	releaseRoot := filepath.Join(t.TempDir(), "releases")

	setViper(t, "fileSystem", packsRoot)
	setViper(t, "packsReleaseDir", releaseRoot)
	// Keep the background pointer watcher idle during deterministic tests;
	// the injected store is shared, so commits are visible immediately.
	setViper(t, "packsReleaseWatchInterval", "1h")

	store, err := packrelease.NewStore(releaseRoot)
	require.NoError(t, err)
	replace(t, &newPackReleaseStore, func(string, ...packrelease.StoreOption) (*packrelease.Store, error) {
		return store, nil
	})

	router := gin.New()
	setupStaticFiles(router)
	return router, store
}

// stageAPIPack stages a batch with the given file contents.
func stageAPIPack(t *testing.T, store *packrelease.Store, id string, files map[string]string) *packrelease.Batch {
	t.Helper()
	batch, err := store.BeginBatch(id)
	require.NoError(t, err)
	for name, content := range files {
		require.NoError(t, batch.WriteFile(name, []byte(content)))
	}
	return batch
}

// publishAPIPack stages and commits a batch.
func publishAPIPack(t *testing.T, store *packrelease.Store, id string, files map[string]string, opts ...packrelease.CommitOptions) *packrelease.Release {
	t.Helper()
	batch := stageAPIPack(t, store, id, files)
	var opt packrelease.CommitOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	rel, err := store.Commit(batch, opt)
	require.NoError(t, err)
	return rel
}

// listPacks performs GET /packs/sqlite/list through the router and returns the
// recorder plus decoded file names.
func listPacks(t *testing.T, router *gin.Engine) (*httptest.ResponseRecorder, []string) {
	t.Helper()
	rec := get(router, "/packs/sqlite/list")
	require.Equal(t, http.StatusOK, rec.Code)
	var files []string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &files))
	return rec, files
}

// MARK: Scenario 1 — atomic switch through the production router

func TestPackReleaseRouterSuccessfulSwitch(t *testing.T) {
	router, store := setupPackReleaseRouter(t)

	publishAPIPack(t, store, "v1", map[string]string{
		"ENLanguageData.sqlite": "api-gen1-english",
		"FRLanguageData.sqlite": "api-gen1-french",
	})

	rec, files := listPacks(t, router)
	assert.Equal(t, "v1", rec.Header().Get(packrelease.HeaderReleaseID))
	assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, files)

	rec = get(router, "/packs/sqlite/ENLanguageData.sqlite")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "api-gen1-english", rec.Body.String())
	assert.Equal(t, "v1", rec.Header().Get(packrelease.HeaderReleaseID))
	assert.Equal(t, `attachment; filename="ENLanguageData.sqlite"`, rec.Header().Get("Content-Disposition"))

	// The refresh publishes the complete next batch: updated English, the same
	// French and a new German pack. The switch is one pointer swap.
	publishAPIPack(t, store, "v2", map[string]string{
		"ENLanguageData.sqlite": "api-gen2-english-updated",
		"FRLanguageData.sqlite": "api-gen1-french",
		"DELanguageData.sqlite": "api-gen2-german",
	}, packrelease.CommitOptions{
		ExpectedFiles: []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite", "DELanguageData.sqlite"},
	})

	rec, files = listPacks(t, router)
	assert.Equal(t, "v2", rec.Header().Get(packrelease.HeaderReleaseID))
	assert.Equal(t, []string{"DELanguageData.sqlite", "ENLanguageData.sqlite", "FRLanguageData.sqlite"}, files)

	rec = get(router, "/packs/sqlite/ENLanguageData.sqlite")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "api-gen2-english-updated", rec.Body.String())
	assert.Equal(t, "v2", rec.Header().Get(packrelease.HeaderReleaseID))

	rec = get(router, "/packs/sqlite/DELanguageData.sqlite")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "api-gen2-german", rec.Body.String())

	// The list and download endpoints share state: every name in the new list
	// downloads from the new generation, and the removed name is gone.
	for _, name := range files {
		rec = get(router, "/packs/sqlite/"+name)
		require.Equal(t, http.StatusOK, rec.Code, name)
		assert.Equal(t, "v2", rec.Header().Get(packrelease.HeaderReleaseID), name)
	}

	rec = get(router, "/packs/sqlite/ITLanguageData.sqlite")
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.JSONEq(t, `{"error": "File not found"}`, rec.Body.String())
}

// MARK: Scenario 2 — failed switch rollback through the production router

func TestPackReleaseRouterSwitchFailureRollback(t *testing.T) {
	router, store := setupPackReleaseRouter(t)

	publishAPIPack(t, store, "v1", map[string]string{
		"ENLanguageData.sqlite": "stable-english-v1",
		"FRLanguageData.sqlite": "stable-french-v1",
	})

	// (a) A last-moment switch failure: the new generation is rolled back and
	// the old release keeps serving list and downloads.
	failing := stageAPIPack(t, store, "v2", map[string]string{
		"ENLanguageData.sqlite": "broken-english-v2",
		"ITLanguageData.sqlite": "broken-italian-v2",
	})
	_, err := store.Commit(failing, packrelease.CommitOptions{
		BeforePointerSwitch: func(*packrelease.Release) error {
			return errors.New("injected switch failure")
		},
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, packrelease.ErrSwitchAborted)

	rec, files := listPacks(t, router)
	assert.Equal(t, "v1", rec.Header().Get(packrelease.HeaderReleaseID))
	assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, files)

	rec = get(router, "/packs/sqlite/ENLanguageData.sqlite")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "stable-english-v1", rec.Body.String())
	assert.Equal(t, "v1", rec.Header().Get(packrelease.HeaderReleaseID))

	// The failed batch's new file must not appear in the list or download.
	rec = get(router, "/packs/sqlite/ITLanguageData.sqlite")
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.JSONEq(t, `{"error": "File not found"}`, rec.Body.String())

	// (b) A validation failure (half-written/empty pack) is rejected too.
	halfWritten := stageAPIPack(t, store, "v2-half", map[string]string{
		"ENLanguageData.sqlite": "partial",
		"ITLanguageData.sqlite": "",
	})
	_, err = store.Commit(halfWritten, packrelease.CommitOptions{})
	require.Error(t, err)
	assert.ErrorIs(t, err, packrelease.ErrInvalidBatch)

	rec, files = listPacks(t, router)
	assert.Equal(t, "v1", rec.Header().Get(packrelease.HeaderReleaseID))
	assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, files)

	// (c) The service keeps accepting requests and a later healthy switch
	// succeeds — no poisoning from the failed attempts.
	publishAPIPack(t, store, "v2", map[string]string{
		"ENLanguageData.sqlite": "healthy-english-v2",
		"ITLanguageData.sqlite": "healthy-italian-v2",
	})

	rec, files = listPacks(t, router)
	assert.Equal(t, "v2", rec.Header().Get(packrelease.HeaderReleaseID))
	assert.Equal(t, []string{"ENLanguageData.sqlite", "ITLanguageData.sqlite"}, files)

	rec = get(router, "/packs/sqlite/ENLanguageData.sqlite")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "healthy-english-v2", rec.Body.String())

	rec = get(router, "/packs/sqlite/FRLanguageData.sqlite")
	assert.Equal(t, http.StatusNotFound, rec.Code, "the replaced batch no longer contains French")
}

// MARK: Scenario 3 — switch concurrent with a transfer through the real router

func TestPackReleaseRouterConcurrentDownloadAndSwitch(t *testing.T) {
	router, store := setupPackReleaseRouter(t)

	gen1 := make([]byte, 8<<20)
	block1 := []byte("ROUTER-GEN-1-pack-block-0123456789-abcdef\n")
	for i := range gen1 {
		gen1[i] = block1[i%len(block1)]
	}
	gen2 := make([]byte, 8<<20)
	block2 := []byte("ROUTER-GEN-2-pack-block-0123456789-ABCDEF\n")
	for i := range gen2 {
		gen2[i] = block2[i%len(block2)]
	}

	publishAPIPack(t, store, "v1", map[string]string{
		"BigLanguageData.sqlite": string(gen1),
	})

	// Serve the real Gin router over TCP so the client transfer and the
	// switch interleave exactly as in production.
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)

	type result struct {
		release string
		body    []byte
		err     error
	}
	resultCh := make(chan result, 1)
	firstChunk := make(chan struct{})
	var once sync.Once

	go func() {
		resp, err := http.Get(server.URL + "/packs/sqlite/BigLanguageData.sqlite")
		if err != nil {
			resultCh <- result{err: err}
			return
		}
		defer resp.Body.Close()

		var body []byte
		buf := make([]byte, 16*1024)
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				body = append(body, buf[:n]...)
				once.Do(func() { close(firstChunk) })
				time.Sleep(2 * time.Millisecond) // keep the transfer in flight
			}
			if readErr != nil {
				if errors.Is(readErr, io.EOF) {
					resultCh <- result{release: resp.Header.Get(packrelease.HeaderReleaseID), body: body}
					return
				}
				resultCh <- result{release: resp.Header.Get(packrelease.HeaderReleaseID), body: body, err: readErr}
				return
			}
		}
	}()

	select {
	case <-firstChunk:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the first download chunk")
	}

	time.Sleep(25 * time.Millisecond)
	publishAPIPack(t, store, "v2", map[string]string{
		"BigLanguageData.sqlite": string(gen2),
		"DELanguageData.sqlite":  "router-gen2-german",
	})

	select {
	case got := <-resultCh:
		require.NoError(t, got.err)
		assert.Equal(t, "v1", got.release, "the in-flight response must remain on generation v1")
		assert.True(t, bytes.Equal(got.body, gen1), "the in-flight response must not mix generation v2 bytes")
	case <-time.After(30 * time.Second):
		t.Fatal("concurrent download did not finish")
	}

	// After the switch, new requests use the new state through the same router.
	rec := get(router, "/packs/sqlite/list")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "v2", rec.Header().Get(packrelease.HeaderReleaseID))
	var files []string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &files))
	assert.Equal(t, []string{"BigLanguageData.sqlite", "DELanguageData.sqlite"}, files)

	resp, err := http.Get(server.URL + "/packs/sqlite/BigLanguageData.sqlite")
	require.NoError(t, err)
	defer resp.Body.Close()
	body2, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, "v2", resp.Header.Get(packrelease.HeaderReleaseID))
	assert.True(t, bytes.Equal(body2, gen2))
}

// MARK: Configuration resolution

func TestPackReleaseWatchIntervalConfig(t *testing.T) {
	t.Run("viper duration", func(t *testing.T) {
		setViper(t, "packsReleaseWatchInterval", "250ms")
		assert.Equal(t, 250*time.Millisecond, packReleaseWatchInterval())
	})

	t.Run("environment fallback", func(t *testing.T) {
		setViper(t, "packsReleaseWatchInterval", "")
		t.Setenv("PACKS_RELEASE_WATCH_INTERVAL", "1s")
		assert.Equal(t, time.Second, packReleaseWatchInterval())
	})

	t.Run("invalid duration falls back to two seconds", func(t *testing.T) {
		setViper(t, "packsReleaseWatchInterval", "not-a-duration")
		assert.Equal(t, 2*time.Second, packReleaseWatchInterval())
	})

	t.Run("default two seconds", func(t *testing.T) {
		setViper(t, "packsReleaseWatchInterval", "")
		t.Setenv("PACKS_RELEASE_WATCH_INTERVAL", "")
		assert.Equal(t, 2*time.Second, packReleaseWatchInterval())
	})
}

func TestSetupPackReleaseStoreHonorsEnvRoot(t *testing.T) {
	packsRoot := t.TempDir()
	sqlitePath := filepath.Join(packsRoot, "sqlite")
	require.NoError(t, os.MkdirAll(sqlitePath, 0o700))
	writeTestFile(t, filepath.Join(sqlitePath, "ENLanguageData.sqlite"), "legacy-en")

	releaseRoot := t.TempDir()
	t.Setenv("PACKS_RELEASE_DIR", releaseRoot)
	setViper(t, "packsReleaseDir", "")
	setViper(t, "packsReleaseWatchInterval", "1h")

	var seenRoot string
	replace(t, &newPackReleaseStore, func(root string, _ ...packrelease.StoreOption) (*packrelease.Store, error) {
		seenRoot = root
		return packrelease.NewStore(root)
	})

	handler := setupPackReleaseStore(packsRoot, sqlitePath)
	require.NotNil(t, handler)
	assert.Equal(t, filepath.Clean(releaseRoot), filepath.Clean(seenRoot))
	// The store root and its generations directory were created.
	assert.DirExists(t, filepath.Join(releaseRoot, packrelease.GenerationsDir))
	// The legacy loose directory was adopted as the current release.
	rec := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(rec)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/packs/sqlite/list", nil)
	handler.List(ctx)
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "legacy", rec.Header().Get(packrelease.HeaderReleaseID))
	assert.Contains(t, rec.Body.String(), "ENLanguageData.sqlite")
}
