// SPDX-License-Identifier: GPL-3.0-or-later

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/scribe-org/scribe-server/internal/packrelease"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeCLIFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

func TestPackPublishRun(t *testing.T) {
	t.Run("publishes a complete batch and prints the result", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "release")
		src := t.TempDir()
		writeCLIFile(t, filepath.Join(src, "ENLanguageData.sqlite"), "cli-en")
		writeCLIFile(t, filepath.Join(src, "FRLanguageData.sqlite"), "cli-fr")

		var stdout, stderr bytes.Buffer
		code := run([]string{"-root", root, "-src", src, "-id", "cli-v1",
			"-expect", "ENLanguageData.sqlite,FRLanguageData.sqlite"}, &stdout, &stderr)

		assert.Equal(t, 0, code, "stderr: %s", stderr.String())
		assert.Contains(t, stdout.String(), "published release cli-v1 with 2 pack file(s)")
		assert.Contains(t, stdout.String(), "ENLanguageData.sqlite (6 bytes")
		assert.Empty(t, stderr.String())

		// The pointer and generation are on disk and reloadable.
		store, err := packrelease.NewStore(root)
		require.NoError(t, err)
		require.NotNil(t, store.Current())
		assert.Equal(t, "cli-v1", store.Current().ID())
		en, info, err := store.Current().Open("ENLanguageData.sqlite")
		require.NoError(t, err)
		defer en.Close()
		assert.Equal(t, int64(len("cli-en")), info.Size())
	})

	t.Run("missing arguments returns exit code 2", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := run([]string{"-root", t.TempDir()}, &stdout, &stderr)
		assert.Equal(t, 2, code)
		assert.Contains(t, stderr.String(), "usage: packpublish")
	})

	t.Run("flag parse error returns exit code 2", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := run([]string{"-unknown-flag"}, &stdout, &stderr)
		assert.Equal(t, 2, code)
	})

	t.Run("failed validation keeps the previous release and exits 1", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "release")
		srcV1 := t.TempDir()
		writeCLIFile(t, filepath.Join(srcV1, "ENLanguageData.sqlite"), "stable")
		var out bytes.Buffer
		require.Equal(t, 0, run([]string{"-root", root, "-src", srcV1, "-id", "v1"}, &out, &bytes.Buffer{}))

		srcV2 := t.TempDir()
		writeCLIFile(t, filepath.Join(srcV2, "ENLanguageData.sqlite"), "new")
		writeCLIFile(t, filepath.Join(srcV2, "Half.sqlite"), "")

		var stderr bytes.Buffer
		code := run([]string{"-root", root, "-src", srcV2, "-id", "v2"}, &bytes.Buffer{}, &stderr)
		assert.Equal(t, 1, code)
		assert.Contains(t, stderr.String(), "publish failed")
		assert.True(t, strings.Contains(stderr.String(), `"v1" remains active`))

		store, err := packrelease.NewStore(root)
		require.NoError(t, err)
		assert.Equal(t, "v1", store.Current().ID())
	})

	t.Run("PACKS_RELEASE_DIR environment supplies the root default", func(t *testing.T) {
		root := t.TempDir()
		t.Setenv("PACKS_RELEASE_DIR", root)
		src := t.TempDir()
		writeCLIFile(t, filepath.Join(src, "ENLanguageData.sqlite"), "env-root")

		var stdout, stderr bytes.Buffer
		code := run([]string{"-src", src, "-id", "env-v1"}, &stdout, &stderr)
		assert.Equal(t, 0, code, "stderr: %s", stderr.String())
		assert.Contains(t, stdout.String(), "published release env-v1")
	})
}
