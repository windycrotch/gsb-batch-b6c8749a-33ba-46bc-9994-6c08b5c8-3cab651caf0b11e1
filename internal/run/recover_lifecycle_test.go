// Copyright 2026 Benjamin Touchard (Kolapsis)
// SPDX-License-Identifier: Apache-2.0

package run

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/kolapsis/palier/internal/compose"
	"github.com/kolapsis/palier/internal/docker"
	"github.com/kolapsis/palier/internal/plan"
)

// insertRun records a run as an interrupted Palier would have left it: running, with its checkpoint and modified flag.
func insertRun(t *testing.T, e *Engine, stack string, modified bool, cp *Checkpoint) int64 {
	t.Helper()
	body, _ := json.Marshal(cp)
	plan := `{"steps":[{"changes":[{"service":"app","from":"1","to":"2"}]}]}`
	res, err := e.DB.Exec(`INSERT INTO runs (stack, status, dry_run, author, plan, checkpoint, modified, started)
		VALUES (?, ?, 0, 'auto', ?, ?, ?, ?)`, stack, Running, plan, string(body), modified, now())
	if err != nil {
		t.Fatal(err)
	}
	id, _ := res.LastInsertId()
	return id
}

// planOf is a one-step plan to Begin a run with.
func planOf(t *testing.T) *plan.Plan {
	t.Helper()
	return &plan.Plan{Steps: []plan.Step{{Changes: []plan.Change{{Service: "app", From: "1", To: "2"}}}}}
}

func status(t *testing.T, e *Engine, id int64) (string, string) {
	t.Helper()
	var s, msg string
	if err := e.DB.QueryRow(`SELECT status, error FROM runs WHERE id = ?`, id).Scan(&s, &msg); err != nil {
		t.Fatal(err)
	}
	return s, msg
}

func checkpointOf(t *testing.T, e *Engine, id int64) *Checkpoint {
	t.Helper()
	var body string
	if err := e.DB.QueryRow(`SELECT checkpoint FROM runs WHERE id = ?`, id).Scan(&body); err != nil {
		t.Fatal(err)
	}
	var cp Checkpoint
	if err := json.Unmarshal([]byte(body), &cp); err != nil {
		t.Fatal(err)
	}
	return &cp
}

// composeLog reads the arguments of every docker-compose the fake recorded.
func composeLog(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	return strings.Split(strings.TrimSpace(string(data)), "\n")
}

func TestRecoveredRunReadsConsistently(t *testing.T) {
	// The run query interface must show, for a recovered run, the terminal status, the reason naming the verified step,
	// and the step progress that matches the checkpoint the stack was left at.
	e, fe, _ := newEngine(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "compose.yaml")
	verified := "services:\n  app:\n    image: docker.io/app:1.5\n"
	if err := os.WriteFile(file, []byte(verified), 0o644); err != nil {
		t.Fatal(err)
	}
	fe.containers = []docker.Container{{ID: "aaaa", ImageID: "sha256:one", State: "running",
		Labels: map[string]string{"com.docker.compose.service": "app", "com.docker.compose.project": "s"}}}
	cp := &Checkpoint{Step: 1, Project: compose.Project{Name: "s", WorkingDir: dir, ConfigFiles: []string{file}},
		Files:    []compose.FileState{{Path: file, Data: verified, Mode: 0o644}},
		Services: []Saved{{Name: "app", Image: "docker.io/app", Tag: "1.5", ImageID: "sha256:one"}}}
	id := insertRun(t, e, "s", true, cp)
	if err := e.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	view, err := Load(context.Background(), e.DB, id)
	if err != nil {
		t.Fatal(err)
	}
	if view.Status != RolledBack {
		t.Errorf("status = %q, want rolled_back", view.Status)
	}
	if !strings.Contains(view.Error, "after step 1") {
		t.Errorf("error = %q, want it to name step 1", view.Error)
	}
	if view.StepsDone != 1 || view.ChangesApplied != 1 {
		t.Errorf("progress: %d steps done, %d changes applied, want 1 and 1", view.StepsDone, view.ChangesApplied)
	}
	if len(view.Events) == 0 || !strings.Contains(view.Events[len(view.Events)-1].Message, "result") {
		t.Errorf("no final result event: %+v", view.Events)
	}
}

func TestRestoreIsIdempotent(t *testing.T) {
	// Restoring the same checkpoint twice must not recreate the stack the second time: this is what keeps a recovery
	// that is interrupted and restarted from rebuilding the containers again.
	e, fe, log := newEngine(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "compose.yaml")
	verified := "services:\n  app:\n    image: docker.io/app:1.5\n"
	if err := os.WriteFile(file, []byte(verified), 0o644); err != nil {
		t.Fatal(err)
	}
	fe.containers = []docker.Container{{ID: "aaaa", ImageID: "sha256:one", State: "running",
		Labels: map[string]string{"com.docker.compose.service": "app", "com.docker.compose.project": "s"}}}
	cp := &Checkpoint{Step: 1, Project: compose.Project{Name: "s", WorkingDir: dir, ConfigFiles: []string{file}},
		Files:    []compose.FileState{{Path: file, Data: verified, Mode: 0o644}},
		Services: []Saved{{Name: "app", Image: "docker.io/app", Tag: "1.5", ImageID: "sha256:one"}}}
	// The stack is at the checkpoint already, so the first restore writes nothing and recreates nothing.
	if err := e.restore(context.Background(), 1, cp); err != nil {
		t.Fatal(err)
	}
	if err := e.restore(context.Background(), 1, cp); err != nil {
		t.Fatal(err)
	}
	if n := countUp(t, log); n != 0 {
		t.Errorf("restore ran `up` %d times on a stack already at the checkpoint", n)
	}
	if fe.tagCalls < 1 {
		t.Errorf("the original images were never retagged")
	}
}

// countUp counts the `up` invocations in a compose call log.
func countUp(t *testing.T, log string) int {
	t.Helper()
	n := 0
	for _, line := range composeLog(t, log) {
		for _, f := range strings.Fields(line) {
			if f == "up" {
				n++
			}
		}
	}
	return n
}

func TestAtCheckpointNeedsServicesUp(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "compose.yaml")
	if err := os.WriteFile(file, []byte("services:\n  app:\n    image: docker.io/app:1.5\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cp := &Checkpoint{Step: 1, Project: compose.Project{Name: "s", WorkingDir: dir, ConfigFiles: []string{file}},
		Services: []Saved{{Name: "app", Image: "docker.io/app", Tag: "1.5", ImageID: "sha256:one"}}}
	for _, c := range []struct {
		name   string
		state  string
		image  string
		result bool
	}{
		{"running on the checkpoint image", "running", "sha256:one", true},
		{"running on another image", "running", "sha256:two", false},
		{"stopped on the checkpoint image", "exited", "sha256:one", false},
	} {
		e, fe, _ := newEngine(t)
		fe.containers = []docker.Container{{ID: "aaaa", ImageID: c.image, State: c.state,
			Labels: map[string]string{"com.docker.compose.service": "app", "com.docker.compose.project": "s"}}}
		if got := e.atCheckpoint(context.Background(), cp); got != c.result {
			t.Errorf("%s: atCheckpoint = %v, want %v", c.name, got, c.result)
		}
	}
}

func TestRecoverModifiedButUntouchedEndsAbandoned(t *testing.T) {
	// The run was marked as a possible change (a backup archive or a volume copy may have stopped services) but it was
	// interrupted before any, and the stack is exactly at the step-0 checkpoint. It ends abandoned and nothing is touched.
	e, fe, _ := newEngine(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "compose.yaml")
	original := "services:\n  app:\n    image: docker.io/app:1\n"
	if err := os.WriteFile(file, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}
	fe.containers = []docker.Container{{ID: "aaaa", ImageID: "sha256:old", State: "running",
		Labels: map[string]string{"com.docker.compose.service": "app", "com.docker.compose.project": "s"}}}
	cp := &Checkpoint{Step: 0, Project: compose.Project{Name: "s", WorkingDir: dir, ConfigFiles: []string{file}},
		Files:    []compose.FileState{{Path: file, Data: original, Mode: 0o644}},
		Services: []Saved{{Name: "app", Image: "docker.io/app", Tag: "1", ImageID: "sha256:old"}}}
	id := insertRun(t, e, "s", true, cp)
	if err := e.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s, _ := status(t, e, id); s != Abandoned {
		t.Fatalf("status = %q, want abandoned", s)
	}
	if fe.tagCalls != 0 || fe.recreated != 0 {
		t.Errorf("a stack already at its checkpoint was touched: %d tags, %d recreations", fe.tagCalls, fe.recreated)
	}
}

func TestRecoverBeforeModificationDoesNotTouchStack(t *testing.T) {
	e, fe, _ := newEngine(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "compose.yaml")
	original := "services:\n  app:\n    image: docker.io/app:1\n"
	if err := os.WriteFile(file, []byte(original), 0o644); err != nil {
		t.Fatal(err)
	}
	fe.containers = []docker.Container{{ID: "aaaa", ImageID: "sha256:old", State: "running",
		Labels: map[string]string{"com.docker.compose.service": "app", "com.docker.compose.project": "s"}}}
	st := &Checkpoint{Step: 0, Project: compose.Project{Name: "s", WorkingDir: dir, ConfigFiles: []string{file}}}

	id := insertRun(t, e, "s", false, st)
	if err := e.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s, _ := status(t, e, id); s != Abandoned {
		t.Fatalf("status = %q, want abandoned", s)
	}
	got, err := os.ReadFile(file)
	if err != nil || string(got) != original {
		t.Fatalf("the Compose file changed: %q, %v", got, err)
	}
	if fe.tagCalls != 0 {
		t.Errorf("an image was retagged though nothing changed")
	}
	if fe.recreated != 0 {
		t.Errorf("the stack was recreated though nothing changed")
	}
}

func TestRecoverAfterModificationRewindsToLastVerifiedStep(t *testing.T) {
	e, fe, _ := newEngine(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "compose.yaml")
	// The stack is at step 1: the file holds the verified tag, and the running container holds its image.
	verified := "services:\n  app:\n    image: docker.io/app:1.5\n"
	if err := os.WriteFile(file, []byte(verified), 0o644); err != nil {
		t.Fatal(err)
	}
	fe.containers = []docker.Container{{ID: "aaaa", ImageID: "sha256:one", State: "running",
		Labels: map[string]string{"com.docker.compose.service": "app", "com.docker.compose.project": "s"}}}
	cp := &Checkpoint{Step: 1, Project: compose.Project{Name: "s", WorkingDir: dir, ConfigFiles: []string{file}},
		Files:    []compose.FileState{{Path: file, Data: verified, Mode: 0o644}},
		Services: []Saved{{Name: "app", Image: "docker.io/app", Tag: "1.5", ImageID: "sha256:one"}}}

	id := insertRun(t, e, "s", true, cp)
	if err := e.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	s, msg := status(t, e, id)
	if s != RolledBack {
		t.Fatalf("status = %q, want rolled_back (%s)", s, msg)
	}
	if !strings.Contains(msg, "after step 1") {
		t.Errorf("the error does not name the verified step: %q", msg)
	}
	got, _ := os.ReadFile(file)
	if string(got) != verified {
		t.Errorf("the file is not the verified step's: %q", got)
	}
	after := checkpointOf(t, e, id)
	if after.Step != 1 {
		t.Errorf("the recorded step = %d, want 1", after.Step)
	}
}

func TestRecoverIsIdempotentOnASecondCall(t *testing.T) {
	e, fe, _ := newEngine(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "compose.yaml")
	verified := "services:\n  app:\n    image: docker.io/app:1.5\n"
	if err := os.WriteFile(file, []byte(verified), 0o644); err != nil {
		t.Fatal(err)
	}
	fe.containers = []docker.Container{{ID: "aaaa", ImageID: "sha256:one", State: "running",
		Labels: map[string]string{"com.docker.compose.service": "app", "com.docker.compose.project": "s"}}}
	cp := &Checkpoint{Step: 1, Project: compose.Project{Name: "s", WorkingDir: dir, ConfigFiles: []string{file}},
		Files:    []compose.FileState{{Path: file, Data: verified, Mode: 0o644}},
		Services: []Saved{{Name: "app", Image: "docker.io/app", Tag: "1.5", ImageID: "sha256:one"}}}
	id := insertRun(t, e, "s", true, cp)

	// First recovery is interrupted before it finishes (a second call sees the run terminal now).
	if err := e.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s, _ := status(t, e, id); s != RolledBack {
		t.Fatalf("first recovery = %q", s)
	}
	firstTags, firstRecreate := fe.tagCalls, fe.recreated

	// A second recovery finds no running run, and must not touch anything.
	if err := e.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if fe.tagCalls != firstTags || fe.recreated != firstRecreate {
		t.Errorf("a second recovery retagged %d images and recreated %d containers", fe.tagCalls-firstTags, fe.recreated-firstRecreate)
	}
}

func TestRecoverSecondAttemptConverges(t *testing.T) {
	// A recovery stopped after it recreated the stack: the containers now run the checkpoint image. A second recovery
	// must not pull them down and up again.
	e, fe, _ := newEngine(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "compose.yaml")
	verified := "services:\n  app:\n    image: docker.io/app:1.5\n"
	if err := os.WriteFile(file, []byte(verified), 0o644); err != nil {
		t.Fatal(err)
	}
	fe.containers = []docker.Container{{ID: "aaaa", ImageID: "sha256:one", State: "running",
		Labels: map[string]string{"com.docker.compose.service": "app", "com.docker.compose.project": "s"}}}
	cp := &Checkpoint{Step: 1, Project: compose.Project{Name: "s", WorkingDir: dir, ConfigFiles: []string{file}},
		Files:    []compose.FileState{{Path: file, Data: verified, Mode: 0o644}},
		Services: []Saved{{Name: "app", Image: "docker.io/app", Tag: "1.5", ImageID: "sha256:one"}}}
	id := insertRun(t, e, "s", true, cp)

	// Leave the run running but put the stack at the checkpoint, as a recovery interrupted after `up` would.
	if err := e.restore(context.Background(), id, cp); err != nil {
		t.Fatal(err)
	}
	// Now simulate a second attempt: mark it running again and recover.
	if _, err := e.DB.Exec(`UPDATE runs SET status = ? WHERE id = ?`, Running, id); err != nil {
		t.Fatal(err)
	}
	fe.recreated = 0
	if err := e.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if fe.recreated != 0 {
		t.Errorf("the second attempt recreated %d containers, want 0", fe.recreated)
	}
}

func TestSweepKeepsCopiesOfRunningAndFailedRuns(t *testing.T) {
	e, fe, _ := newEngine(t)
	// A copy of a running run, one of a failed run, and one of a finished run.
	fe.volumes["palier-run-running-x-0"] = map[string]string{"palier.run": "1"}
	fe.volumes["palier-run-failed-x-0"] = map[string]string{"palier.run": "2"}
	fe.volumes["palier-run-done-x-0"] = map[string]string{"palier.run": "3"}
	fe.volumes["palier-run-rolled-x-0"] = map[string]string{"palier.run": "4"}
	for id, st := range map[int]string{1: Running, 2: Failed, 3: Done, 4: RolledBack} {
		if _, err := e.DB.Exec(`INSERT INTO runs (id, stack, status, dry_run, author, plan, started) VALUES (?, 's', ?, 0, 'auto', '{}', ?)`, id, st, now()); err != nil {
			t.Fatal(err)
		}
	}
	e.sweep(context.Background())

	var left []string
	for name := range fe.volumes {
		left = append(left, name)
	}
	slices.Sort(left)
	if want := []string{"palier-run-failed-x-0", "palier-run-running-x-0"}; !slices.Equal(left, want) {
		t.Fatalf("copies left = %v, want %v", left, want)
	}
}

func TestSweepDropsHelperContainers(t *testing.T) {
	e, fe, _ := newEngine(t)
	fe.containers = []docker.Container{
		{ID: "helper111111", State: "exited", Labels: map[string]string{"palier.helper": "copy"}},
		{ID: "real22222222", State: "running", Labels: map[string]string{"com.docker.compose.service": "app"}},
	}
	e.sweep(context.Background())
	for _, c := range fe.containers {
		if strings.HasPrefix(c.ID, "helper") {
			t.Fatalf("the throwaway container %s was not removed", c.ID)
		}
	}
	if len(fe.containers) != 1 || fe.containers[0].ID != "real22222222" {
		t.Fatalf("the sweep left %+v", fe.containers)
	}
}

func TestBeginRefusesASecondRunOnTheSameStack(t *testing.T) {
	e, _, _ := newEngine(t)
	p := planOf(t)
	if _, err := e.Begin(context.Background(), "s", p, "auto", false); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Begin(context.Background(), "s", p, "auto", false); err != ErrBusy {
		t.Fatalf("second Begin = %v, want ErrBusy", err)
	}
}
