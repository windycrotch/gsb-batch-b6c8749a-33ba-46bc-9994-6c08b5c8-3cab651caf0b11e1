// SPDX-License-Identifier: GPL-3.0-or-later

package api

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/scribe-org/scribe-server/internal/packrelease"
	"github.com/spf13/viper"
)

// defaultReleaseDirName is the release store directory created next to the
// served packs directory. It is a sibling of fileSystem (default "./packs")
// so the generic /packs file server can never expose staging batches or
// generation internals.
const defaultReleaseDirName = "packs-sqlite-releases"

// newPackReleaseStore is the factory used to construct the release store. It
// is a package variable so integration tests can inject a store they keep a
// reference to and publish switches against the live router.
var newPackReleaseStore = packrelease.NewStore

// setupPackReleaseStore builds the shared atomic release store backing the
// /packs/sqlite/list and /packs/sqlite/<name>.sqlite endpoints.
//
// Resolution order for the release root:
//  1. the packsReleaseDir viper key (config file),
//  2. the PACKS_RELEASE_DIR environment variable,
//  3. <parent of fileSystem>/packs-sqlite-releases.
//
// If the store has no persisted current pointer (fresh install or an
// existing deployment that still receives loose files in packs/sqlite), the
// legacy SQLite directory is adopted as an in-memory release. This keeps the
// previous on-disk layout fully working until the first batch is published
// through the atomic staging/commit flow.
//
// A fatal store initialization error is reported through fatalf and the
// caller skips registering the pack routes (in production fatalf exits).
func setupPackReleaseStore(packsAbsPath, sqlitePath string) *packrelease.Handler {
	releaseDir := viper.GetString("packsReleaseDir")
	if releaseDir == "" {
		releaseDir = os.Getenv("PACKS_RELEASE_DIR")
	}
	if releaseDir == "" {
		releaseDir = filepath.Join(filepath.Dir(packsAbsPath), defaultReleaseDirName)
	}

	releaseAbs, err := filepath.Abs(releaseDir)
	if err != nil {
		fatalf("Error resolving pack release path %s: %v", releaseDir, err)
		return nil
	}

	store, err := newPackReleaseStore(releaseAbs)
	if err != nil {
		fatalf("Failed to initialize pack release store at %s: %v", releaseAbs, err)
		return nil
	}

	if loadErr := store.PointerLoadError(); loadErr != nil {
		log.Printf("Warning: Could not load pack release pointer: %v", loadErr)
	}

	if store.Current() == nil {
		// Compatibility bridge for the classic loose-directory layout used by
		// the existing update/deploy flow and by the unit-test fixtures.
		if _, adoptErr := store.AdoptLegacy(sqlitePath, "legacy"); adoptErr != nil {
			log.Printf("Warning: No published SQLite release and legacy directory %s is unavailable: %v", sqlitePath, adoptErr)
		}
	}

	log.Printf("SQLite pack release store: %s (current release: %s)", releaseAbs, currentReleaseID(store))

	// Observe atomic pointer switches performed by an external refresh
	// publisher (e.g. cmd/packpublish or update_data.sh). The in-process
	// snapshot used by list/download is advanced only after the new
	// generation is fully materialized and its pointer renamed into place.
	watchInterval := packReleaseWatchInterval()
	go store.Watch(context.Background(), watchInterval, func(err error) {
		log.Printf("Warning: Pack release pointer reload failed: %v", err)
	})
	log.Printf("SQLite pack release pointer polling interval: %s", watchInterval)

	return packrelease.NewHandler(store)
}

// packReleaseWatchInterval resolves the pointer-polling interval from the
// packsReleaseWatchInterval viper key or PACKS_RELEASE_WATCH_INTERVAL env
// (a Go duration such as "500ms" or "2s"); invalid or empty values default
// to 2 seconds.
func packReleaseWatchInterval() time.Duration {
	raw := viper.GetString("packsReleaseWatchInterval")
	if raw == "" {
		raw = os.Getenv("PACKS_RELEASE_WATCH_INTERVAL")
	}
	if raw == "" {
		return 2 * time.Second
	}
	interval, err := time.ParseDuration(raw)
	if err != nil || interval <= 0 {
		log.Printf("Warning: Invalid packsReleaseWatchInterval %q, using 2s", raw)
		return 2 * time.Second
	}
	return interval
}

// currentReleaseID returns the active release id for logging, or "none".
func currentReleaseID(store *packrelease.Store) string {
	if rel := store.Current(); rel != nil {
		return rel.ID()
	}
	return "none"
}
