package skipdirs

import (
	"os"
	"path/filepath"
	"testing"
)

// Folders that hold other people's code or generated output must never be read
// as the project's own: a downloaded VS Code build under .vscode-test made the
// extractor read tens of megabytes of minified JavaScript (found 2026-10-19 on
// the Malveon monorepo: minutes to check, and routes from VS Code itself
// listed as "evidence").
func TestToolFoldersAreSkipped(t *testing.T) {
	for _, name := range []string{
		// downloaded editor builds used by extension tests
		".vscode-test", ".vscode-test-web",
		// tool caches and build output
		".cache", ".parcel-cache", ".angular", ".expo", ".vercel", ".output", ".nx", ".wrangler", ".sst", ".serverless", ".aws-sam",
		// package-manager stores
		".yarn", ".pnpm-store",
		// other languages' caches and downloads
		".gradle", ".terraform", ".tox", ".mypy_cache", ".pytest_cache", ".ruff_cache",
	} {
		if !Names[name] {
			t.Errorf("%s holds generated or downloaded code but is not skipped", name)
		}
	}
}

// The list matches a folder's name anywhere in the tree, so a name a real app
// can use for its own code or a page route (target, out, public, tests) must
// never be on it: skipping it would hide real code.
func TestRealFolderNamesAreNotSkipped(t *testing.T) {
	for _, name := range []string{
		"src", "app", "lib", "api", "components", "pages", "public", "docs", "scripts",
		"test", "tests", "e2e", "target", "out", "bin", "obj", "packages", "apps", "server", "client",
		".github", ".vscode", ".claude", ".cursor", ".agents", ".husky",
	} {
		if Names[name] {
			t.Errorf("%s can be a real source folder but is skipped", name)
		}
	}
}

// A folder that holds its own Git repository (a cloned test fixture, a vendored
// checkout) is not part of the project being read: Git itself does not treat it
// as part of the parent. Found 2026-11-26 when eval/phase0/work held 18 clones
// and a file cap ended the walk before it reached internal/.
func TestANestedRepositoryIsNotPartOfTheProject(t *testing.T) {
	root := t.TempDir()
	nested := filepath.Join(root, "work", "clone")
	plain := filepath.Join(root, "work", "plain")
	for _, d := range []string{nested, plain} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(nested, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if !NestedRepo(nested) {
		t.Error("a folder with its own .git must be skipped")
	}
	if NestedRepo(plain) {
		t.Error("a folder without .git must not be skipped, whatever its name")
	}
	if NestedRepo(filepath.Join(root, "work")) {
		t.Error("the parent of a nested repo is still the project")
	}
}

// A linked worktree or a submodule has a .git FILE, not a folder.
func TestAGitFileMarksANestedRepositoryToo(t *testing.T) {
	d := t.TempDir()
	if err := os.WriteFile(filepath.Join(d, ".git"), []byte("gitdir: ../x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if !NestedRepo(d) {
		t.Error("a .git file marks a nested repository")
	}
}
