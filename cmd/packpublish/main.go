// SPDX-License-Identifier: GPL-3.0-or-later

// Command packpublish atomically publishes a complete batch of *.sqlite pack
// files into a packrelease store that the Scribe server uses for
// /packs/sqlite/list and /packs/sqlite/<name>.sqlite.
//
// It is the publisher side of the atomic switch described in
// internal/packrelease:
//
//  1. all *.sqlite files are copied from -src into a private staging batch
//     (files still being written by the refresh process are never visible),
//  2. the batch is validated (safe names, non-empty files, checksums and an
//     optional exact -expect file set),
//  3. the batch is moved into an immutable generation and the current pointer
//     is replaced with one atomic rename,
//  4. the running Scribe server picks the switch up through its pointer
//     watcher (or on restart / Reload).
//
// On failure the previous release stays active and the command exits non-zero;
// failed batches never appear in the list.
//
// Example (the local repeatable sample uses the same library in-process):
//
//	packpublish -root ./packs-sqlite-releases -src ./scribe_data_sqlite_export \
//	    -expect ENLanguageData.sqlite,FRLanguageData.sqlite,DELanguageData.sqlite
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/scribe-org/scribe-server/internal/packrelease"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run parses arguments and performs the publish. It returns the process exit
// code so the command is testable without calling os.Exit.
func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("packpublish", flag.ContinueOnError)
	flags.SetOutput(stderr)

	root := flags.String("root", os.Getenv("PACKS_RELEASE_DIR"),
		"release store root (default: $PACKS_RELEASE_DIR; the server defaults to <fileSystem-parent>/packs-sqlite-releases)")
	src := flags.String("src", "", "directory containing the complete *.sqlite batch to publish")
	id := flags.String("id", "", "generation id (default: timestamp + sequence)")
	expect := flags.String("expect", "", "comma-separated exact base file names the batch must contain")

	if err := flags.Parse(args); err != nil {
		return 2 // flag package already printed the error/usage
	}

	if *root == "" || *src == "" {
		fmt.Fprintln(stderr, "usage: packpublish -root <release-store-dir> -src <sqlite-batch-dir> [-id <generation-id>] [-expect a.sqlite,b.sqlite]")
		return 2
	}

	var expected []string
	for _, name := range strings.Split(*expect, ",") {
		if name = strings.TrimSpace(name); name != "" {
			expected = append(expected, name)
		}
	}

	store, err := packrelease.NewStore(*root)
	if err != nil {
		fmt.Fprintf(stderr, "✗ open release store: %v\n", err)
		return 1
	}

	rel, err := store.Publish(*id, *src, packrelease.CommitOptions{ExpectedFiles: expected})
	if err != nil {
		// The store guarantees the previous release is still current.
		fmt.Fprintf(stderr, "✗ publish failed; current release %q remains active: %v\n", currentID(store), err)
		return 1
	}

	fmt.Fprintf(stdout, "✓ published release %s with %d pack file(s)\n", rel.ID(), len(rel.Files()))
	fmt.Fprintf(stdout, "  generation directory: %s\n", rel.Dir())
	for _, f := range rel.Files() {
		fmt.Fprintf(stdout, "  - %s (%d bytes, sha256=%s)\n", f.Name, f.Size, f.SHA256)
	}
	fmt.Fprintln(stdout, "  The Scribe server's list and download endpoints now serve this generation (pointer watcher picks it up automatically).")
	return 0
}

func currentID(store *packrelease.Store) string {
	if rel := store.Current(); rel != nil {
		return rel.ID()
	}
	return "none"
}
