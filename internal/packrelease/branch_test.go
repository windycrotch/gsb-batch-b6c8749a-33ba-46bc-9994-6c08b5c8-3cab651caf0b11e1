// SPDX-License-Identifier: GPL-3.0-or-later

package packrelease

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// MARK: Publisher directory flow (used by cmd/packpublish)

func TestPublishFromDirectory(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	require.NoError(t, err)

	src := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(src, "ENLanguageData.sqlite"), []byte("dir-en"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(src, "FRLanguageData.sqlite"), []byte("dir-fr"), 0o600))
	// Auxiliary files and subdirectories are not part of the batch.
	require.NoError(t, os.WriteFile(filepath.Join(src, "notes.txt"), []byte("ignore me"), 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(src, "Subdir.sqlite"), 0o700))

	// Empty id generates a unique id; the expected set pins the batch.
	rel, err := store.Publish("", src, CommitOptions{
		ExpectedFiles: []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"},
	})
	require.NoError(t, err)
	assert.NotEmpty(t, rel.ID())
	assert.Equal(t, []string{"ENLanguageData.sqlite", "FRLanguageData.sqlite"}, rel.FileNames())
	assert.Equal(t, rel, store.Current())

	// A mismatched expected set fails and leaves the published release active.
	_, err = store.Publish("v2", src, CommitOptions{
		ExpectedFiles: []string{"ENLanguageData.sqlite"},
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidBatch)
	assert.Equal(t, rel.ID(), store.Current().ID())

	// A missing source directory is an error.
	_, err = store.Publish("v3", filepath.Join(t.TempDir(), "missing"), CommitOptions{})
	require.Error(t, err)
	assert.Equal(t, rel.ID(), store.Current().ID())
}

// MARK: Handler edge cases

func TestHandlerWithoutRelease(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := newTestStore(t) // no commit -> current is nil
	handler := NewHandler(store)

	listRec := httptest.NewRecorder()
	listCtx, _ := gin.CreateTestContext(listRec)
	listCtx.Request = httptest.NewRequest(http.MethodGet, "/packs/sqlite/list", nil)
	handler.List(listCtx)
	assert.Equal(t, http.StatusInternalServerError, listRec.Code)
	assert.JSONEq(t, `{"error":"Could not read directory"}`, listRec.Body.String())

	dlRec := httptest.NewRecorder()
	dlCtx, _ := gin.CreateTestContext(dlRec)
	dlCtx.Request = httptest.NewRequest(http.MethodGet, "/packs/sqlite/ENLanguageData.sqlite", nil)
	handler.Download(dlCtx, "ENLanguageData.sqlite")
	assert.Equal(t, http.StatusNotFound, dlRec.Code)
	assert.JSONEq(t, `{"error":"File not found"}`, dlRec.Body.String())
}

func TestHandlerRejectsUnsafeName(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store := newTestStore(t)
	publishFiles(t, store, "v1", map[string]string{"ENLanguageData.sqlite": "en"})
	handler := NewHandler(store)

	rec := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(rec)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/packs/sqlite/../evil.sqlite", nil)
	handler.Download(ctx, "../evil.sqlite")
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.JSONEq(t, `{"error":"Invalid filename"}`, rec.Body.String())
}

// MARK: Reload / pointer persistence error branches

func TestReloadPointerBranches(t *testing.T) {
	t.Run("missing pointer is a no-op", func(t *testing.T) {
		store := newTestStore(t)
		require.Nil(t, store.Current())
		require.NoError(t, store.Reload())
		require.Nil(t, store.Current())
	})

	t.Run("corrupt pointer json", func(t *testing.T) {
		root := t.TempDir()
		store, err := NewStore(root)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(root, PointerName), []byte("{not json"), 0o600))

		err = store.Reload()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "parse")
		assert.Nil(t, store.Current())

		// Construction surfaces the same load problem without failing.
		reopened, err := NewStore(root)
		require.NoError(t, err)
		assert.Error(t, reopened.PointerLoadError())
	})

	t.Run("unsafe pointer id", func(t *testing.T) {
		root := t.TempDir()
		store, err := NewStore(root)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(root, PointerName),
			[]byte(`{"id":"../escape"}`), 0o600))
		err = store.Reload()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid generation id")
	})

	t.Run("pointer references a missing generation", func(t *testing.T) {
		root := t.TempDir()
		store, err := NewStore(root)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(root, PointerName),
			[]byte(`{"id":"ghost"}`), 0o600))
		err = store.Reload()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read manifest")
		assert.Nil(t, store.Current())
	})

	t.Run("manifest id mismatch", func(t *testing.T) {
		root := t.TempDir()
		store, err := NewStore(root)
		require.NoError(t, err)
		genDir := filepath.Join(root, GenerationsDir, "broken")
		require.NoError(t, os.MkdirAll(genDir, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(genDir, ManifestName),
			[]byte(`{"formatVersion":1,"id":"some-other-id","files":[]}`), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(root, PointerName),
			[]byte(`{"id":"broken"}`), 0o600))

		err = store.Reload()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "does not match directory")
	})

	t.Run("manifest references a missing pack file", func(t *testing.T) {
		root := t.TempDir()
		store, err := NewStore(root)
		require.NoError(t, err)
		genDir := filepath.Join(root, GenerationsDir, "broken")
		require.NoError(t, os.MkdirAll(genDir, 0o700))
		manifest := Manifest{
			FormatVersion: ManifestFormatVersion,
			ID:            "broken",
			Files:         []File{{Name: "ENLanguageData.sqlite", Size: 1}},
		}
		data, err := json.MarshalIndent(manifest, "", "  ")
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(genDir, ManifestName), data, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(root, PointerName),
			[]byte(`{"id":"broken"}`), 0o600))

		err = store.Reload()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing ENLanguageData.sqlite")
	})
}

func TestWatchStopsOnContextCancel(t *testing.T) {
	store := newTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// A non-positive interval falls back to the default; the canceled context
	// makes Watch return immediately.
	store.Watch(ctx, 0, func(error) { t.Fatal("onError must not be called") })
}

// MARK: Batch validation edges

func TestBeginBatchRejectsUnsafeID(t *testing.T) {
	store := newTestStore(t)
	_, err := store.BeginBatch("../escape")
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidBatch)
}

func TestCommitRejectsForeignBatch(t *testing.T) {
	storeA := newTestStore(t)
	storeB := newTestStore(t)
	batch := stageBatch(t, storeA, "v1", map[string]string{"ENLanguageData.sqlite": "en"})

	_, err := storeB.Commit(batch, CommitOptions{})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidBatch)
	assert.Nil(t, storeB.Current())
}

func TestStagedBatchRejectsSubdirectoryAndIgnoresAuxFiles(t *testing.T) {
	store := newTestStore(t)

	// A subdirectory inside the batch is rejected.
	bad := stageBatch(t, store, "dir-batch", map[string]string{"ENLanguageData.sqlite": "en"})
	require.NoError(t, os.Mkdir(filepath.Join(bad.Dir(), "nested"), 0o700))
	_, err := store.Commit(bad, CommitOptions{})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidBatch)
	assert.Contains(t, err.Error(), "unexpected directory")

	// Auxiliary (non-.sqlite) files such as a still-temp name are ignored,
	// while the finished .sqlite file is published.
	good := stageBatch(t, store, "aux-batch", map[string]string{"ENLanguageData.sqlite": "en-final"})
	require.NoError(t, os.WriteFile(filepath.Join(good.Dir(), "ENLanguageData.sqlite.tmp"), []byte("partial"), 0o600))
	rel, err := store.Commit(good, CommitOptions{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ENLanguageData.sqlite"}, rel.FileNames())
}

func TestExpectedFilesReportsExtra(t *testing.T) {
	store := newTestStore(t)
	batch := stageBatch(t, store, "v1", map[string]string{
		"ENLanguageData.sqlite": "en",
		"FRLanguageData.sqlite": "fr",
	})
	_, err := store.Commit(batch, CommitOptions{
		ExpectedFiles: []string{"ENLanguageData.sqlite"},
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInvalidBatch)
	assert.Contains(t, err.Error(), "extra=[FRLanguageData.sqlite]")
}

func TestAdoptLegacyMissingDirectory(t *testing.T) {
	store := newTestStore(t)
	_, err := store.AdoptLegacy(filepath.Join(t.TempDir(), "does-not-exist"), "legacy")
	require.Error(t, err)
}

func TestStoreClockOption(t *testing.T) {
	fixed := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	store, err := NewStore(t.TempDir(), withClock(func() time.Time { return fixed }))
	require.NoError(t, err)

	rel := publishFiles(t, store, "clocked", map[string]string{"ENLanguageData.sqlite": "en"})
	assert.Equal(t, fixed, rel.Manifest().CreatedAt)
}

func TestNewStoreFailsWhenRootIsAFile(t *testing.T) {
	rootFile := filepath.Join(t.TempDir(), "a-file")
	require.NoError(t, os.WriteFile(rootFile, []byte("not a directory"), 0o600))
	_, err := NewStore(rootFile)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "create generations directory")
}

func TestOpenDirectoryNamedInManifest(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "Dir.sqlite"), 0o700))
	rel := &Release{
		manifest: Manifest{
			FormatVersion: ManifestFormatVersion,
			ID:            "dir-release",
			Files:         []File{{Name: "Dir.sqlite", Size: 0}},
		},
		dir: dir,
	}
	f, _, err := rel.Open("Dir.sqlite")
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrNotFound)
	if f != nil {
		_ = f.Close()
	}
}

func TestPointerWriteFailureKeepsOldRelease(t *testing.T) {
	store := newTestStore(t)
	publishFiles(t, store, "v1", map[string]string{"ENLanguageData.sqlite": "v1"})

	// Fail every temp pointer-file write; the commit retries and then aborts.
	realWriteFile := store.writeFile
	store.writeFile = func(path string, data []byte, perm os.FileMode) error {
		if strings.HasPrefix(filepath.Base(path), "."+PointerName+".tmp") {
			return errors.New("disk write denied")
		}
		return realWriteFile(path, data, perm)
	}

	batch := stageBatch(t, store, "v2", map[string]string{"ENLanguageData.sqlite": "v2"})
	_, err := store.Commit(batch, CommitOptions{})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrSwitchAborted)
	assert.Equal(t, "v1", store.Current().ID())
}

func TestReleaseAccessorsAndLegacyAdoption(t *testing.T) {
	legacyDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(legacyDir, "ENLanguageData.sqlite"), []byte("legacy-en"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(legacyDir, "notes.txt"), []byte("n"), 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(legacyDir, "Folder.sqlite"), 0o700))

	store := newTestStore(t)
	rel, err := store.AdoptLegacy(legacyDir, "legacy-1")
	require.NoError(t, err)
	assert.Equal(t, "legacy-1", rel.ID())
	assert.Equal(t, legacyDir, rel.Dir())
	assert.True(t, rel.Legacy())
	assert.True(t, store.Current() == rel)

	assert.True(t, rel.Has("ENLanguageData.sqlite"))
	assert.False(t, rel.Has("notes.txt"))
	assert.Equal(t, []string{"ENLanguageData.sqlite"}, rel.FileNames())

	// Files() returns a defensive copy.
	files := rel.Files()
	require.Len(t, files, 1)
	files[0].Name = "mutated.sqlite"
	assert.Equal(t, "ENLanguageData.sqlite", rel.Files()[0].Name)

	// The adopted release opens its loose-directory file.
	f, info, err := rel.Open("ENLanguageData.sqlite")
	require.NoError(t, err)
	defer f.Close()
	assert.Equal(t, int64(len("legacy-en")), info.Size())

	// Opening a directory-named pack name resolves to an error (the fixture
	// contains Folder.sqlite as a directory, which is not in the manifest).
	_, _, err = rel.Open("Folder.sqlite")
	assert.ErrorIs(t, err, ErrNotFound)
}
