package extractor

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A cloned repository inside the project (a test fixture, a vendored checkout)
// is not the project's own code. Found 2026-11-26: eval/phase0/work held 18
// clones and the walk spent its budget on them before reaching internal/.
func TestACloneInsideTheProjectIsNotRead(t *testing.T) {
	root := t.TempDir()
	write := func(rel, body string) {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("server.js", "const app = require('express')();\napp.get('/mine', (req, res) => res.send('ok'));\n")
	write("work/clone/server.js", "const app = require('express')();\napp.get('/theirs', (req, res) => res.send('ok'));\n")
	if err := os.Mkdir(filepath.Join(root, "work", "clone", ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	g, err := Extract(root)
	if err != nil {
		t.Fatal(err)
	}
	mine, theirs := false, false
	for _, n := range g.Nodes {
		if strings.Contains(n.File, "clone") {
			theirs = true
		}
		if n.Path == "/mine" {
			mine = true
		}
		if n.Path == "/theirs" {
			theirs = true
		}
	}
	if !mine {
		t.Error("the project's own route must still be read")
	}
	if theirs {
		t.Error("a route inside a nested clone was read as the project's own")
	}
}

// A linked git worktree has a .git FILE (gitdir: ...), not a folder. Reported
// 2026-11-26: worktrees under eval/phase0b/work were still read as project code.
func TestAWorktreeInsideTheProjectIsNotRead(t *testing.T) {
	root := t.TempDir()
	write := func(rel, body string) {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("server.js", "const app = require('express')();\napp.get('/mine', (req, res) => res.send('ok'));\n")
	write("work/wt/server.js", "const app = require('express')();\napp.get('/theirs', (req, res) => res.send('ok'));\n")
	write("work/wt/.git", "gitdir: ../../.git/worktrees/wt\n")
	g, err := Extract(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range g.Nodes {
		if n.Path == "/theirs" || strings.Contains(strings.ReplaceAll(n.File, "\\", "/"), "work/wt") {
			t.Fatalf("read %q from a worktree: %s", n.Path, n.File)
		}
	}
}
