// Package skipdirs holds the one shared list of directories that are
// never real source: version control, installed dependencies, and
// build/cache output. Every package that walks the project tree
// (internal/extractor, internal/features, internal/watch,
// internal/checks/overlap, internal/checks/uioverlap) uses this same
// list, so adding a new entry fixes all of them at once.
//
// This package exists specifically because that wasn't true once: each
// of those 5 packages kept its own independent copy of the same base
// list. ".next" got added to internal/features's copy but not
// internal/extractor's, and the extractor spent real time walking
// Next.js's compiled build output as if it were source — citing
// bundled, minified JS chunks as "evidence" instead of the real code
// that produced them, and diluting the common-word frequency filter
// with thousands of generated nodes (2026-09-16, found via a real
// external test against a real Next.js project).
package skipdirs

import (
	"os"
	"path/filepath"
)

// NestedRepo reports whether dir holds its own Git repository (a .git folder, or the
// .git file of a linked worktree or submodule). Such a folder is not part of the
// project being read, as for Git itself: callers skip it, except for their own root.
func NestedRepo(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, ".git"))
	return err == nil
}

// Names is the shared skip set. Framework build-output and language
// dependency/cache directories are grouped by the ecosystem that
// produces them, even though a project only ever has one.
var Names = map[string]bool{
	".git": true, "node_modules": true, "vendor": true,
	"dist": true, "build": true, ".malveon": true,

	// JS/TS framework build output
	".next": true, ".nuxt": true, ".svelte-kit": true, ".turbo": true,

	// Python bytecode cache / virtualenvs
	"__pycache__": true, ".venv": true, "venv": true,

	// test coverage reports, any language
	"coverage": true,

	// Folders that hold other people's code or generated output. Every one is
	// dot-prefixed or a tool's own store: this list matches a folder's name
	// anywhere in the tree, so a plain word a real app can use for its own code
	// or a page route (target, out, public, tests) must never be added.
	//
	// A downloaded editor build used by extension tests: tens of megabytes of
	// minified JavaScript each (found 2026-10-19: a project holding two of them
	// took minutes to check, with VS Code's own routes listed as evidence).
	".vscode-test": true, ".vscode-test-web": true,
	// Tool caches and build output.
	".cache": true, ".parcel-cache": true, ".angular": true, ".expo": true, ".vercel": true,
	".output": true, ".nx": true, ".wrangler": true, ".sst": true, ".serverless": true, ".aws-sam": true,
	// Package-manager stores.
	".yarn": true, ".pnpm-store": true,
	// Other languages' caches and downloads.
	".gradle": true, ".terraform": true, ".tox": true,
	".mypy_cache": true, ".pytest_cache": true, ".ruff_cache": true,
}
