// Copyright 2026 Benjamin Touchard (Kolapsis)
// SPDX-License-Identifier: Apache-2.0

package run

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/kolapsis/palier/internal/docker"
	"github.com/kolapsis/palier/internal/store"
)

// fakeEngine is the Docker engine API a recovery talks to, with just enough state to tell a restore from a re-creation.
type fakeEngine struct {
	mu         sync.Mutex
	containers []docker.Container
	volumes    map[string]map[string]string
	tagCalls   int
	recreated  int
	srv        *httptest.Server
}

func newFakeEngine(t *testing.T) *fakeEngine {
	f := &fakeEngine{volumes: map[string]map[string]string{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeEngine) client(t *testing.T) *docker.Client {
	t.Helper()
	c, err := docker.New(f.srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (f *fakeEngine) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	path := r.URL.Path
	switch {
	case strings.HasPrefix(path, "/images/") && strings.HasSuffix(path, "/tag"):
		f.tagCalls++
		json.NewEncoder(w).Encode(map[string]any{})
	case strings.HasPrefix(path, "/images/"):
		// An image exists: recovery only checks for the helper and for an image it retags.
		json.NewEncoder(w).Encode(map[string]any{})
	case path == "/containers/json":
		json.NewEncoder(w).Encode(f.filtered(r.URL.Query().Get("filters")))
	case strings.HasPrefix(path, "/containers/") && strings.HasSuffix(path, "/json"):
		id := strings.TrimSuffix(strings.TrimPrefix(path, "/containers/"), "/json")
		for _, c := range f.containers {
			if c.ID == id {
				var d docker.ContainerDetail
				d.ID, d.Image = c.ID, c.ImageID
				d.State.Status = c.State
				d.HostConfig.RestartPolicy.Name = "unless-stopped"
				json.NewEncoder(w).Encode(d)
				return
			}
		}
		http.NotFound(w, r)
	case path == "/volumes":
		var out struct {
			Volumes []struct {
				Name   string
				Labels map[string]string
			}
		}
		for name, labels := range f.volumes {
			out.Volumes = append(out.Volumes, struct {
				Name   string
				Labels map[string]string
			}{name, labels})
		}
		json.NewEncoder(w).Encode(out)
	case strings.HasPrefix(path, "/volumes/") && r.Method == http.MethodDelete:
		name, _ := url.PathUnescape(strings.TrimPrefix(path, "/volumes/"))
		delete(f.volumes, name)
		w.WriteHeader(http.StatusNoContent)
	case strings.HasPrefix(path, "/containers/") && r.Method == http.MethodDelete:
		id := strings.SplitN(strings.TrimPrefix(path, "/containers/"), "?", 2)[0]
		for i, c := range f.containers {
			if c.ID == id {
				f.containers = append(f.containers[:i], f.containers[i+1:]...)
				break
			}
		}
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/containers/create"):
		f.recreated++
		json.NewEncoder(w).Encode(map[string]string{"Id": "new" + strings.Repeat("0", 10)})
	default:
		json.NewEncoder(w).Encode(map[string]any{})
	}
}

// filtered returns the containers matching the label filters the engine gives: a label present, or project=value.
func (f *fakeEngine) filtered(raw string) []docker.Container {
	var wants map[string]any
	if raw == "" || json.Unmarshal([]byte(raw), &wants) != nil {
		return f.containers
	}
	labels, _ := wants["label"].([]any)
	var out []docker.Container
	for _, c := range f.containers {
		ok := true
		for _, l := range labels {
			s, _ := l.(string)
			key, val, hasVal := strings.Cut(s, "=")
			got, present := c.Labels[key]
			if !present || (hasVal && got != val) {
				ok = false
				break
			}
		}
		if ok {
			out = append(out, c)
		}
	}
	return out
}

// fakeCompose puts a docker-compose on the PATH that records its arguments and reports success, so a recovery drives the
// stack the way compose.Run would, without a real engine. It returns the path of the call log.
func fakeCompose(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	log := filepath.Join(dir, "calls")
	script := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '" + log + "'\nexit 0\n"
	if err := os.WriteFile(filepath.Join(dir, "docker-compose"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return log
}

// newEngine builds an Engine over the fake engine, a fresh database and a Compose fake. It returns the path of the log
// where the fake records each docker-compose call.
func newEngine(t *testing.T) (*Engine, *fakeEngine, string) {
	t.Helper()
	fe := newFakeEngine(t)
	dir := t.TempDir()
	db, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	log := fakeCompose(t)
	e := &Engine{DB: db, Docker: fe.client(t), DockerHost: fe.srv.URL, DataDir: dir}
	return e, fe, log
}
