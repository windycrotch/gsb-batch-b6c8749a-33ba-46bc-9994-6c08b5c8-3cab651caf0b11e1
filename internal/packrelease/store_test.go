// SPDX-License-Identifier: GPL-3.0-or-later

package packrelease

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MARK: Test helpers

// newTestStore creates a Store rooted in a fresh temporary directory.
func newTestStore(t *testing.T) *Store {
	t.Helper()
	store, err := NewStore(t.TempDir())
	require.NoError(t, err)
	return store
}

// stageBatch begins a batch and writes the given file contents into it.
func stageBatch(t *testing.T, store *Store, id string, files map[string]string) *Batch {
	t.Helper()
	batch, err := store.BeginBatch(id)
	require.NoError(t, err)
	for name, content := range files {
		require.NoError(t, batch.WriteFile(name, []byte(content)))
	}
	return batch
}

// publishFiles stages and commits a batch in one step.
func publishFiles(t *testing.T, store *Store, id string, files map[string]string, opts ...CommitOptions) *Release {
	t.Helper()
	batch := stageBatch(t, store, id, files)
	var opt CommitOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	rel, err := store.Commit(batch, opt)
	require.NoError(t, err)
	return rel
}

// payload builds a deterministic payload of exactly size bytes tagged with
// tag, so a reader can verify it received one exact generation's bytes.
func payload(tag string, size int) []byte {
	block := []byte(tag + "-pack-block-0123456789-abcdefghijklmnopqrstuvwxyz\n")
	out := make([]byte, size)
	for i := range out {
		out[i] = block[i%len(block)]
	}
	return out
}

// newTestHTTPServer wires the packrelease Handler to a Gin engine and returns
// the server (closed by test cleanup).
func newTestHTTPServer(t *testing.T, store *Store) *httptest.Server {
	t.Helper()
	previousMode := gin.Mode()
	gin.SetMode(gin.TestMode)
	t.Cleanup(func() { gin.SetMode(previousMode) })

	router := gin.New()
	handler := NewHandler(store)
	router.GET("/packs/sqlite/list", handler.List)
	router.GET("/packs/sqlite/:name", func(c *gin.Context) {
		handler.Download(c, c.Param("name"))
	})

	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	return server
}

func getJSON(t *testing.T, url string) (int, http.Header, []string, string) {
	t.Helper()
	resp, err := http.Get(url)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	var names []string
	// The list endpoint returns a JSON array; download responses are not JSON
	// arrays of strings, so only decode when the caller hits /list.
	if bytes.HasSuffix([]byte(url), []byte("/list")) {
		require.NoError(t, json.Unmarshal(body, &names))
	}
	return resp.StatusCode, resp.Header, names, string(body)
}

func sha256HexString(content string) string {
	sum := sha256.Sum256([]byte(content))
	return fmt.Sprintf("%x", sum)
}

func TestSafePackNames(t *testing.T) {
	for name, want := range map[string]bool{
		"ENLanguageData.sqlite": true,
		"en.sqlite":             true,
		"a-b_c.1.sqlite":        true,
		"":                      false,
		".sqlite":               true, // base name is non-empty and has the suffix
		"ENLanguageData.SQLITE": false,
		"ENLanguageData":        false,
		"../evil.sqlite":        false,
		"..\\evil.sqlite":       false,
		"dir/EN.sqlite":         false,
		"dir\\EN.sqlite":        false,
		"EN.sqlite\x00":         false,
		"EN.sqlite.tmp":         false,
		"EN.sqlite/":            false,
	} {
		assert.Equal(t, want, SafePackName(name), "SafePackName(%q)", name)
	}

	for id, want := range map[string]bool{
		"v1":               true,
		"20260101T000000Z": true,
		"gen-0001-ab12cd":  true,
		"":                 false,
		"../v1":            false,
		"v1/../../etc":     false,
		"v 1":              false,
		"v1;rm -rf":        false,
		".":                false,
		"..":               false,
	} {
		assert.Equal(t, want, SafeGenerationID(id), "SafeGenerationID(%q)", id)
	}
}

// MARK: Scenario 1 — successful atomic switch

func TestCommitSuccessfulSwitch(t *testing.T) {
	store := newTestStore(t)
	root := store.Root()

	v1Files := map[string]string{
		"ENLanguageData.sqlite": "generation-one-english-bytes",
		"FRLanguageData.sqlite": "generation-one-french-bytes",
	}
	rel1 := publishFiles(t, store, "v1", v1Files)

	assert.Equal(t, "v1", rel1.ID())
	assert.Same(t, rel1, store.Current())
	assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, rel1.FileNames())

	// The pointer was persisted atomically and names the new generation.
	pointerData, err := os.ReadFile(filepath.Join(root, PointerName))
	require.NoError(t, err)
	var pointer pointerFile
	require.NoError(t, json.Unmarshal(pointerData, &pointer))
	assert.Equal(t, "v1", pointer.ID)

	// The manifest travelled with the generation and records checksums.
	manifestData, err := os.ReadFile(filepath.Join(root, GenerationsDir, "v1", ManifestName))
	require.NoError(t, err)
	var manifest Manifest
	require.NoError(t, json.Unmarshal(manifestData, &manifest))
	assert.Equal(t, ManifestFormatVersion, manifest.FormatVersion)
	require.Len(t, manifest.Files, 2)
	for _, f := range manifest.Files {
		assert.Len(t, f.SHA256, 64, "checksum for %s", f.Name)
		assert.Equal(t, sha256HexString(v1Files[f.Name]), f.SHA256, "checksum for %s", f.Name)
	}

	// Assemble and commit generation two: one updated file, one unchanged
	// file and one brand-new language pack. The ExpectedFiles option proves
	// the whole intended batch is present before the switch.
	v2Files := map[string]string{
		"ENLanguageData.sqlite": "generation-two-english-UPDATED-bytes",
		"FRLanguageData.sqlite": "generation-one-french-bytes",
		"DELanguageData.sqlite": "generation-two-german-bytes",
	}
	rel2 := publishFiles(t, store, "v2", v2Files, CommitOptions{
		ExpectedFiles: []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite", "DELanguageData.sqlite"},
	})

	// The single shared snapshot now points at generation two, and the file
	// set is the complete new batch (sorted).
	require.Same(t, rel2, store.Current())
	assert.Equal(t, "v2", store.Current().ID())
	assert.Equal(t, []string{"DELanguageData.sqlite", "ENLanguageData.sqlite", "FRLanguageData.sqlite"}, store.Current().FileNames())

	// The previous generation is immutable and still on disk with its bytes.
	oldEN, err := os.ReadFile(filepath.Join(root, GenerationsDir, "v1", "ENLanguageData.sqlite"))
	require.NoError(t, err)
	assert.Equal(t, v1Files["ENLanguageData.sqlite"], string(oldEN))

	// A fresh store on the same root (server restart / another process) loads
	// the switched pointer and serves generation two.
	reloaded, err := NewStore(root)
	require.NoError(t, err)
	require.NotNil(t, reloaded.Current())
	assert.Equal(t, "v2", reloaded.Current().ID())
	en, info, err := reloaded.Current().Open("ENLanguageData.sqlite")
	require.NoError(t, err)
	defer en.Close()
	body, err := io.ReadAll(en)
	require.NoError(t, err)
	assert.Equal(t, v2Files["ENLanguageData.sqlite"], string(body))
	assert.Equal(t, int64(len(v2Files["ENLanguageData.sqlite"])), info.Size())

	// The HTTP list and download endpoints share the new snapshot.
	router := gin.New()
	handler := NewHandler(store)
	router.GET("/packs/sqlite/list", handler.List)
	router.GET("/packs/sqlite/:name", func(c *gin.Context) { handler.Download(c, c.Param("name")) })

	listRec := httptest.NewRecorder()
	listReq := httptest.NewRequest(http.MethodGet, "/packs/sqlite/list", nil)
	router.ServeHTTP(listRec, listReq)
	require.Equal(t, http.StatusOK, listRec.Code)
	assert.Equal(t, "v2", listRec.Header().Get(HeaderReleaseID))
	var listed []string
	require.NoError(t, json.Unmarshal(listRec.Body.Bytes(), &listed))
	assert.Equal(t, []string{"DELanguageData.sqlite", "ENLanguageData.sqlite", "FRLanguageData.sqlite"}, listed)

	downloadRec := httptest.NewRecorder()
	downloadReq := httptest.NewRequest(http.MethodGet, "/packs/sqlite/DELanguageData.sqlite", nil)
	router.ServeHTTP(downloadRec, downloadReq)
	require.Equal(t, http.StatusOK, downloadRec.Code)
	assert.Equal(t, "v2", downloadRec.Header().Get(HeaderReleaseID))
	assert.Equal(t, v2Files["DELanguageData.sqlite"], downloadRec.Body.String())
	assert.Equal(t, `attachment; filename="DELanguageData.sqlite"`, downloadRec.Header().Get("Content-Disposition"))
	assert.Equal(t, "application/x-sqlite3", downloadRec.Header().Get("Content-Type"))

	// A file that existed only in generation one and is absent from the new
	// batch is no longer downloadable from the current release.
	missingRec := httptest.NewRecorder()
	missingReq := httptest.NewRequest(http.MethodGet, "/packs/sqlite/"+"Gone.sqlite", nil)
	router.ServeHTTP(missingRec, missingReq)
	// "Gone.sqlite" was never in either batch; use the removed FR? FR still
	// exists. Verify an unknown name yields 404 with the historical body.
	require.Equal(t, http.StatusNotFound, missingRec.Code)
	assert.JSONEq(t, `{"error":"File not found"}`, missingRec.Body.String())
}

// MARK: Scenario 2 — failed switch and rollback

func TestCommitFailureRollback(t *testing.T) {
	t.Run("validation failure keeps the previous release serving", func(t *testing.T) {
		store := newTestStore(t)
		publishFiles(t, store, "v1", map[string]string{
			"ENLanguageData.sqlite": "stable-v1-english",
			"FRLanguageData.sqlite": "stable-v1-french",
		})

		// The new batch contains a zero-byte pack — exactly the "half-written
		// file" condition the atomic switch must never expose.
		bad := stageBatch(t, store, "v2-bad", map[string]string{
			"ENLanguageData.sqlite": "v2-english",
			"HalfWritten.sqlite":    "",
		})
		_, err := store.Commit(bad, CommitOptions{})
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInvalidBatch)

		// The old release is still current and the failed generation was never
		// materialized into generations/.
		assert.Equal(t, "v1", store.Current().ID())
		_, statErr := os.Stat(filepath.Join(store.Root(), GenerationsDir, "v2-bad"))
		assert.True(t, os.IsNotExist(statErr))

		server := newTestHTTPServer(t, store)
		status, headers, names, body := getJSON(t, server.URL+"/packs/sqlite/list")
		assert.Equal(t, http.StatusOK, status)
		assert.Equal(t, "v1", headers.Get(HeaderReleaseID))
		assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, names)

		// The failed new file is not listed and cannot be downloaded.
		resp, err := http.Get(server.URL + "/packs/sqlite/HalfWritten.sqlite")
		require.NoError(t, err)
		defer resp.Body.Close()
		assert.Equal(t, http.StatusNotFound, resp.StatusCode)
		respBody, _ := io.ReadAll(resp.Body)
		assert.JSONEq(t, `{"error":"File not found"}`, string(respBody))

		// Old content still downloads byte-for-byte.
		resp, err = http.Get(server.URL + "/packs/sqlite/ENLanguageData.sqlite")
		require.NoError(t, err)
		defer resp.Body.Close()
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "v1", resp.Header.Get(HeaderReleaseID))
		respBody, _ = io.ReadAll(resp.Body)
		assert.Equal(t, "stable-v1-english", string(respBody))
		_ = body
	})

	t.Run("missing expected files aborts the switch", func(t *testing.T) {
		store := newTestStore(t)
		publishFiles(t, store, "v1", map[string]string{"ENLanguageData.sqlite": "v1"})

		batch := stageBatch(t, store, "v2", map[string]string{"ENLanguageData.sqlite": "v2"})
		_, err := store.Commit(batch, CommitOptions{
			ExpectedFiles: []string{"ENLanguageData.sqlite", "DELanguageData.sqlite"},
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrInvalidBatch)
		assert.Contains(t, err.Error(), "missing=")
		assert.Equal(t, "v1", store.Current().ID())
	})

	t.Run("switch hook failure rolls the new generation back and permits retry", func(t *testing.T) {
		store := newTestStore(t)
		publishFiles(t, store, "v1", map[string]string{
			"ENLanguageData.sqlite": "v1-en",
			"FRLanguageData.sqlite": "v1-fr",
		})

		// Simulate a failure at the last moment, after the generation is
		// materialized but before the pointer swap.
		failing := stageBatch(t, store, "v2", map[string]string{
			"ENLanguageData.sqlite": "v2-en",
			"DELanguageData.sqlite": "v2-de",
		})
		_, err := store.Commit(failing, CommitOptions{
			BeforePointerSwitch: func(*Release) error {
				return errors.New("simulated switch failure")
			},
		})
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrSwitchAborted)
		assert.Contains(t, err.Error(), "simulated switch failure")

		// Old version remains active in memory and on the pointer file.
		assert.Equal(t, "v1", store.Current().ID())
		pointerData, readErr := os.ReadFile(filepath.Join(store.Root(), PointerName))
		require.NoError(t, readErr)
		assert.Contains(t, string(pointerData), `"id": "v1"`)

		// The orphaned new generation was rolled back.
		_, statErr := os.Stat(filepath.Join(store.Root(), GenerationsDir, "v2"))
		assert.True(t, os.IsNotExist(statErr))

		server := newTestHTTPServer(t, store)
		status, headers, names, _ := getJSON(t, server.URL+"/packs/sqlite/list")
		assert.Equal(t, http.StatusOK, status)
		assert.Equal(t, "v1", headers.Get(HeaderReleaseID))
		assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, names)

		resp, err := http.Get(server.URL + "/packs/sqlite/DELanguageData.sqlite")
		require.NoError(t, err)
		resp.Body.Close()
		assert.Equal(t, http.StatusNotFound, resp.StatusCode)

		// The service must not refuse subsequent requests or publishes:
		// retry the same generation id with a healthy batch.
		retried := publishFiles(t, store, "v2", map[string]string{
			"ENLanguageData.sqlite": "v2-en-fixed",
			"DELanguageData.sqlite": "v2-de-fixed",
		})
		assert.Equal(t, "v2", retried.ID())
		assert.Equal(t, "v2", store.Current().ID())

		status, headers, names, _ = getJSON(t, server.URL+"/packs/sqlite/list")
		assert.Equal(t, http.StatusOK, status)
		assert.Equal(t, "v2", headers.Get(HeaderReleaseID))
		assert.Equal(t, []string{"DELanguageData.sqlite", "ENLanguageData.sqlite"}, names)

		resp, err = http.Get(server.URL + "/packs/sqlite/ENLanguageData.sqlite")
		require.NoError(t, err)
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "v2-en-fixed", string(body))
	})

	t.Run("pointer rename failure keeps the old release", func(t *testing.T) {
		store := newTestStore(t)
		publishFiles(t, store, "v1", map[string]string{"ENLanguageData.sqlite": "v1-en"})

		// Inject a filesystem failure specifically on the atomic pointer
		// replace (the generation rename still succeeds).
		realRename := store.renameAll
		store.renameAll = func(oldpath, newpath string) error {
			if filepath.Base(newpath) == PointerName {
				return errors.New("access denied by simulated filesystem")
			}
			return realRename(oldpath, newpath)
		}

		batch := stageBatch(t, store, "v2", map[string]string{"ENLanguageData.sqlite": "v2-en"})
		_, err := store.Commit(batch, CommitOptions{})
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrSwitchAborted)

		assert.Equal(t, "v1", store.Current().ID())
		pointerData, readErr := os.ReadFile(filepath.Join(store.Root(), PointerName))
		require.NoError(t, readErr)
		assert.Contains(t, string(pointerData), `"id": "v1"`)
		_, statErr := os.Stat(filepath.Join(store.Root(), GenerationsDir, "v2"))
		assert.True(t, os.IsNotExist(statErr), "orphaned generation must be rolled back")

		// Restore the real filesystem and publish again: the store is healthy.
		store.renameAll = realRename
		rel := publishFiles(t, store, "v2b", map[string]string{"ENLanguageData.sqlite": "v2-en-ok"})
		assert.Equal(t, "v2b", rel.ID())
		assert.Equal(t, "v2b", store.Current().ID())
	})
}

// MARK: External publisher handoff via the pointer file

func TestReloadPicksUpExternalPublisherSwitch(t *testing.T) {
	root := t.TempDir()

	// publisher stands in for the external refresh process / packpublish CLI.
	publisher, err := NewStore(root)
	require.NoError(t, err)
	// serverStore stands in for the long-running Scribe server process.
	serverStore, err := NewStore(root)
	require.NoError(t, err)
	require.Nil(t, serverStore.Current(), "fresh server has no release until pointer exists")

	publishFiles(t, publisher, "v1", map[string]string{"ENLanguageData.sqlite": "external-v1"})
	require.NoError(t, serverStore.Reload())
	require.NotNil(t, serverStore.Current())
	assert.Equal(t, "v1", serverStore.Current().ID())

	// A failed publisher switch does not move the pointer; reload keeps v1.
	failed := stageBatch(t, publisher, "v2-failed", map[string]string{"ENLanguageData.sqlite": "external-v2"})
	_, commitErr := publisher.Commit(failed, CommitOptions{
		BeforePointerSwitch: func(*Release) error { return errors.New("boom") },
	})
	require.Error(t, commitErr)
	require.NoError(t, serverStore.Reload())
	assert.Equal(t, "v1", serverStore.Current().ID())

	// A successful external switch is observed through the pointer.
	publishFiles(t, publisher, "v2", map[string]string{"ENLanguageData.sqlite": "external-v2", "DELanguageData.sqlite": "de"})
	require.NoError(t, serverStore.Reload())
	assert.Equal(t, "v2", serverStore.Current().ID())
	assert.Equal(t, []string{"DELanguageData.sqlite", "ENLanguageData.sqlite"}, serverStore.Current().FileNames())

	// Watch polls and advances on its own.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var watchErrs atomic.Int32
	go serverStore.Watch(ctx, 10*time.Millisecond, func(error) { watchErrs.Add(1) })

	publishFiles(t, publisher, "v3", map[string]string{"ENLanguageData.sqlite": "external-v3"})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if serverStore.Current().ID() == "v3" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	assert.Equal(t, "v3", serverStore.Current().ID())
	assert.Equal(t, int32(0), watchErrs.Load())
}

// MARK: Scenario 3 — switch concurrent with an in-flight download

// TestOpenHandlePinsGeneration verifies at the resource level that a file
// handle opened from one release keeps serving that generation's bytes after
// the store switches to another.
func TestOpenHandlePinsGeneration(t *testing.T) {
	store := newTestStore(t)
	gen1 := payload("GEN1", 256*1024)
	gen2 := payload("GEN2", 256*1024)

	publishFiles(t, store, "v1", map[string]string{"Big.sqlite": string(gen1)})
	rel1 := store.Current()

	f, info, err := rel1.Open("Big.sqlite")
	require.NoError(t, err)
	defer f.Close()
	assert.Equal(t, int64(len(gen1)), info.Size())

	publishFiles(t, store, "v2", map[string]string{"Big.sqlite": string(gen2), "New.sqlite": "new"})
	require.Equal(t, "v2", store.Current().ID())

	// Reading the already-open handle after the switch yields every byte of
	// generation one — no mixing with generation two.
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(gen1, got), "open download handle must stay pinned to the old generation")

	// A fresh open after the switch yields generation two.
	f2, _, err := store.Current().Open("Big.sqlite")
	require.NoError(t, err)
	defer f2.Close()
	got2, err := io.ReadAll(f2)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(gen2, got2))
}

// TestHTTPDownloadCompletesAcrossSwitch drives a real TCP HTTP download with a
// slow client while a switch happens mid-transfer, asserting the full body
// belongs to the generation named by the response header.
func TestHTTPDownloadCompletesAcrossSwitch(t *testing.T) {
	root := t.TempDir()
	publisher, err := NewStore(root)
	require.NoError(t, err)
	serverStore, err := NewStore(root)
	require.NoError(t, err)

	gen1 := payload("API-GEN-1", 8<<20) // 8 MiB
	gen2 := payload("API-GEN-2", 8<<20)
	publishFiles(t, publisher, "v1", map[string]string{"BigLanguageData.sqlite": string(gen1)})
	require.NoError(t, serverStore.Reload())

	server := newTestHTTPServer(t, serverStore)

	type downloadResult struct {
		header string
		body   []byte
		err    error
	}
	resultCh := make(chan downloadResult, 1)
	firstChunk := make(chan struct{})
	var once sync.Once

	go func() {
		resp, err := http.Get(server.URL + "/packs/sqlite/BigLanguageData.sqlite")
		if err != nil {
			resultCh <- downloadResult{err: err}
			return
		}
		defer resp.Body.Close()

		var body bytes.Buffer
		buf := make([]byte, 16*1024)
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				body.Write(buf[:n])
				once.Do(func() { close(firstChunk) })
				// Pace the reader so the transfer is still in flight when the
				// switch lands. The invariant asserted below is independent
				// of the exact timing.
				time.Sleep(2 * time.Millisecond)
			}
			if errors.Is(readErr, io.EOF) {
				break
			}
			if readErr != nil {
				resultCh <- downloadResult{header: resp.Header.Get(HeaderReleaseID), body: body.Bytes(), err: readErr}
				return
			}
		}
		resultCh <- downloadResult{header: resp.Header.Get(HeaderReleaseID), body: body.Bytes()}
	}()

	select {
	case <-firstChunk:
	case <-time.After(5 * time.Second):
		t.Fatal("download never produced its first chunk")
	}

	// Let the server stream enough of the large response to be blocked in
	// transit before performing the atomic switch through the publisher.
	time.Sleep(25 * time.Millisecond)
	publishFiles(t, publisher, "v2", map[string]string{
		"BigLanguageData.sqlite": string(gen2),
		"NewLanguageData.sqlite": "generation-two-new-pack",
	})
	require.NoError(t, serverStore.Reload())

	select {
	case result := <-resultCh:
		require.NoError(t, result.err)
		assert.Equal(t, "v1", result.header, "in-flight response must carry the generation it started from")
		assert.True(t, bytes.Equal(gen1, result.body),
			"in-flight download must contain exactly generation-1 bytes, never mixed generation bytes")
	case <-time.After(30 * time.Second):
		t.Fatal("slow download did not complete")
	}

	// New requests after the switch observe generation two.
	resp, err := http.Get(server.URL + "/packs/sqlite/BigLanguageData.sqlite")
	require.NoError(t, err)
	defer resp.Body.Close()
	body2, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "v2", resp.Header.Get(HeaderReleaseID))
	assert.True(t, bytes.Equal(gen2, body2))

	status, headers, names, _ := getJSON(t, server.URL+"/packs/sqlite/list")
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, "v2", headers.Get(HeaderReleaseID))
	assert.Equal(t, []string{"BigLanguageData.sqlite", "NewLanguageData.sqlite"}, names)
}

// TestConcurrentListDownloadAndSwitch hammers list and download while several
// switches occur, including under -race. Every response must be internally
// consistent with the X-Pack-Release generation it advertises.
func TestConcurrentListDownloadAndSwitch(t *testing.T) {
	store := newTestStore(t)
	server := newTestHTTPServer(t, store)

	// All generation metadata is built up front so reader goroutines only
	// read these maps while the switcher publishes new generations.
	const totalGenerations = 10
	contents := make(map[string][]byte, totalGenerations)
	names := make(map[string][]string, totalGenerations)
	genFiles := make(map[string]map[string]string, totalGenerations)
	for i := 0; i < totalGenerations; i++ {
		id := fmt.Sprintf("g%d", i)
		big := payload(fmt.Sprintf("STORM-GEN-%d", i), 256*1024)
		contents[id] = big
		files := map[string]string{
			"Pack.sqlite":            string(big),
			"Only-" + id + ".sqlite": "small-" + id,
		}
		genFiles[id] = files
		names[id] = []string{"Only-" + id + ".sqlite", "Pack.sqlite"}
	}

	// Publish the first half before traffic starts.
	for i := 0; i < totalGenerations/2; i++ {
		publishFiles(t, store, fmt.Sprintf("g%d", i), genFiles[fmt.Sprintf("g%d", i)])
	}

	var stop atomic.Bool
	var wg sync.WaitGroup

	// List readers: the JSON file set must match the advertised release.
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				resp, err := http.Get(server.URL + "/packs/sqlite/list")
				if err != nil {
					continue
				}
				var got []string
				err = json.NewDecoder(resp.Body).Decode(&got)
				resp.Body.Close()
				if err != nil {
					continue
				}
				rel := resp.Header.Get(HeaderReleaseID)
				if want, ok := names[rel]; ok {
					assert.Equal(t, want, got, "list mismatch for release %s", rel)
				}
			}
		}()
	}

	// Download readers: every byte must match the advertised generation.
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				resp, err := http.Get(server.URL + "/packs/sqlite/Pack.sqlite")
				if err != nil {
					continue
				}
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil {
					continue
				}
				rel := resp.Header.Get(HeaderReleaseID)
				if want, ok := contents[rel]; ok {
					assert.True(t, bytes.Equal(want, body), "download bytes mismatch for release %s", rel)
				}
			}
		}()
	}

	// Switcher publishes the remaining generations one by one.
	for i := totalGenerations / 2; i < totalGenerations; i++ {
		id := fmt.Sprintf("g%d", i)
		publishFiles(t, store, id, genFiles[id])
		time.Sleep(5 * time.Millisecond)
	}

	stop.Store(true)
	wg.Wait()
}
