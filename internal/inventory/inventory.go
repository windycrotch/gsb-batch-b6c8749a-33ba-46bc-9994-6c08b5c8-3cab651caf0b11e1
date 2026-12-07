// Copyright 2026 Benjamin Touchard (Kolapsis)
// SPDX-License-Identifier: Apache-2.0

// Package inventory builds the stacks from the Docker engine and their Compose files, and finds newer versions.
package inventory

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/kolapsis/palier/internal/catalog"
	"github.com/kolapsis/palier/internal/docker"
	"github.com/kolapsis/palier/internal/notes"
	"github.com/kolapsis/palier/internal/registry"
	"github.com/kolapsis/palier/internal/version"
)

// Stack is a Compose project, or a container started outside Compose, which Palier only observes.
type Stack struct {
	Name        string     `json:"name"`
	Observed    bool       `json:"observed_only,omitempty"`
	WorkingDir  string     `json:"working_dir,omitempty"`
	ConfigFiles []string   `json:"config_files,omitempty"`
	EnvFiles    []string   `json:"env_files,omitempty"`
	Services    []*Service `json:"services"`
	Errors      []string   `json:"errors,omitempty"`
	Unused      []Volume   `json:"unused_volumes,omitempty"`
	Scanned     time.Time  `json:"scanned,omitzero"`
}

// Healthy reports whether every service of the stack runs and none is unhealthy.
func (st *Stack) Healthy() bool {
	for _, s := range st.Services {
		if s.State != "running" || s.Health == "unhealthy" {
			return false
		}
	}
	return true
}

// Volume is a Docker volume of a stack that no container mounts, such as the old volume of a database after a major upgrade.
type Volume struct {
	Name       string `json:"name"`
	Mountpoint string `json:"mountpoint"`
	Size       int64  `json:"size"` // -1 when Docker did not measure it
}

// Service is one service of a stack, as it runs.
type Service struct {
	Name            string           `json:"name"`
	Container       string           `json:"container"`
	Image           string           `json:"image"`
	Tag             string           `json:"tag"`
	Digest          string           `json:"digest,omitempty"`
	Version         string           `json:"version,omitempty"`
	VersionSource   string           `json:"version_source,omitempty"`
	Republished     bool             `json:"republished,omitempty"`
	State           string           `json:"state"`
	Healthcheck     bool             `json:"healthcheck"`
	Health          string           `json:"health,omitempty"`
	Restarts        int              `json:"restarts"`
	Mounts          []Mount          `json:"mounts,omitempty"`
	DependsOn       []string         `json:"depends_on,omitempty"`
	Role            string           `json:"role"`
	Available       []Release        `json:"available,omitempty"`
	Maturing        []Release        `json:"maturing,omitempty"`
	Ignored         []string         `json:"ignored,omitempty"`
	Via             []string         `json:"via,omitempty"`
	DetectionError  string           `json:"detection_error,omitempty"`
	ImageID         string           `json:"image_id"`
	Source          string           `json:"source,omitempty"`
	URLs            []string         `json:"urls,omitempty"`
	Ports           []int            `json:"ports,omitempty"`
	BackupHook      string           `json:"backup_hook,omitempty"`
	Backup          string           `json:"backup,omitempty"`
	BackupTo        string           `json:"backup_to,omitempty"`
	Auto            string           `json:"auto,omitempty"`
	Maturation      string           `json:"maturation,omitempty"`
	Notes           []notes.Note     `json:"notes,omitempty"`
	Advisories      []notes.Advisory `json:"advisories,omitempty"`
	NotesError      string           `json:"notes_error,omitempty"`
	Hidden          []string         `json:"hidden,omitempty"`
	BuiltLocally    bool             `json:"built_locally,omitempty"`
	NotInRegistry   bool             `json:"not_in_registry,omitempty"`
	RegistryRefused bool             `json:"registry_refused,omitempty"`

	current      version.V
	digests      []string
	labelVersion string
	roleLabel    string
}

// Mount is a volume or a host directory a service mounts read-write.
type Mount struct {
	Type        string `json:"type"`
	Source      string `json:"source"`
	Destination string `json:"destination"`
}

// Release is a newer tag with its date: the publication of its release note, else the first push Palier saw.
type Release struct {
	Tag    string    `json:"tag"`
	Pushed time.Time `json:"pushed,omitzero"`
}

// Roles of a service in its stack.
const (
	RoleApplication = "application"
	RoleDependency  = "dependency"
	RoleObserved    = "observed"
)

const (
	labelProject     = "com.docker.compose.project"
	labelWorkingDir  = "com.docker.compose.project.working_dir"
	labelConfigFiles = "com.docker.compose.project.config_files"
	labelService     = "com.docker.compose.service"
	labelEnvFiles    = "com.docker.compose.project.environment_file"
	labelDependsOn   = "palier.depends_on"
)

// Scan reads every container of the engine and groups them into stacks.
func Scan(ctx context.Context, dc *docker.Client) ([]*Stack, error) {
	var containers []docker.Container
	if err := dc.Get(ctx, "/containers/json?all=1", &containers); err != nil {
		return nil, err
	}
	self := selfID()
	skip := ""
	for _, c := range containers {
		if self != "" && c.ID == self {
			skip = c.Labels[labelProject]
			if skip == "" {
				skip = "\x00" + c.ID
			}
		}
	}
	stacks := map[string]*Stack{}
	for _, c := range containers {
		if key := c.Labels[labelProject]; key == skip || "\x00"+c.ID == skip {
			continue
		}
		svc, err := inspect(ctx, dc, c)
		if err != nil {
			if strings.Contains(err.Error(), "404") {
				continue
			}
			return nil, err
		}
		project := c.Labels[labelProject]
		key := project
		if project == "" {
			key = "\x00" + svc.Container
		}
		st := stacks[key]
		if st == nil {
			st = &Stack{Name: project, WorkingDir: c.Labels[labelWorkingDir]}
			if project == "" {
				st.Name, st.Observed = svc.Container, true
			} else if files := c.Labels[labelConfigFiles]; files != "" {
				st.ConfigFiles = strings.Split(files, ",")
			}
			if files := c.Labels[labelEnvFiles]; files != "" {
				st.EnvFiles = strings.Split(files, ",")
			}
			stacks[key] = st
		}
		if extra := c.Labels[labelDependsOn]; extra != "" {
			for _, d := range strings.Split(extra, ",") {
				svc.DependsOn = append(svc.DependsOn, strings.TrimSpace(d))
			}
		}
		st.Services = append(st.Services, svc)
	}
	mounted := map[string]bool{}
	for _, c := range containers {
		for _, m := range c.Mounts {
			mounted[m.Name] = mounted[m.Name] || m.Type == "volume"
		}
	}
	var volumes struct{ Volumes []dockerVolume }
	if dc.Get(ctx, "/volumes", &volumes) == nil && orphans(volumes.Volumes, mounted, stacks) {
		measure(ctx, dc, stacks)
	}
	var out []*Stack
	for _, st := range stacks {
		if !st.Observed {
			deps, local, err := readDependsOn(st.ConfigFiles)
			if err != nil {
				st.Errors = append(st.Errors, err.Error())
			}
			for _, s := range st.Services {
				s.DependsOn = append(s.DependsOn, deps[s.Name]...)
				s.BuiltLocally = s.BuiltLocally || local[s.Name]
				if d, err := time.ParseDuration(s.Maturation); s.Maturation != "" && (err != nil || d < 0) {
					st.Errors = append(st.Errors, fmt.Sprintf("label palier.maturation of %s: %q, expected a duration such as 24h, or 0s to propose at once; PALIER_MATURATION applies", s.Name, s.Maturation))
				}
			}
		}
		assignRoles(st)
		slices.SortFunc(st.Services, func(a, b *Service) int { return cmp.Compare(a.Name, b.Name) })
		out = append(out, st)
	}
	slices.SortFunc(out, func(a, b *Stack) int { return cmp.Compare(a.Name, b.Name) })
	slog.Info("stacks found", "stacks", len(out), "containers", len(containers))
	return out, nil
}

func inspect(ctx context.Context, dc *docker.Client, c docker.Container) (*Service, error) {
	var d docker.ContainerDetail
	if err := dc.Get(ctx, "/containers/"+c.ID+"/json", &d); err != nil {
		return nil, err
	}
	var img docker.Image
	// A container being recreated may point to an image that is already gone; its service keeps no image details.
	imgErr := dc.Get(ctx, "/images/"+c.ImageID+"/json", &img)
	ref := registry.ParseRef(d.Config.Image)
	svc := &Service{
		Name:        c.Labels[labelService],
		Container:   strings.TrimPrefix(c.Names[0], "/"),
		Image:       ref.Name(),
		Tag:         ref.Tag,
		State:       d.State.Status,
		Healthcheck: d.Config.Healthcheck != nil && len(d.Config.Healthcheck.Test) > 0 && d.Config.Healthcheck.Test[0] != "NONE",
		Restarts:    d.RestartCount,
	}
	if svc.Name == "" {
		svc.Name = svc.Container
	}
	if d.State.Health != nil {
		svc.Health = d.State.Health.Status
	}
	for _, rd := range img.RepoDigests {
		if name, digest, ok := strings.Cut(rd, "@"); ok && registry.ParseRef(name).Name() == ref.Name() {
			svc.digests = append(svc.digests, digest)
		}
	}
	if len(svc.digests) > 0 {
		svc.Digest = svc.digests[0]
	}
	svc.BuiltLocally = imgErr == nil && len(img.RepoDigests) == 0
	svc.labelVersion = img.Config.Labels["org.opencontainers.image.version"]
	svc.Source = img.Config.Labels["org.opencontainers.image.source"]
	svc.URLs, svc.Ports = addresses(c.Labels, d.Config.Env, c.Ports)
	svc.BackupHook = c.Labels["palier.hook.backup"]
	svc.Backup = c.Labels["palier.backup"]
	svc.BackupTo = strings.TrimSpace(c.Labels["palier.backup.to"])
	svc.Auto = strings.TrimSpace(c.Labels["palier.auto"])
	svc.Maturation = strings.TrimSpace(c.Labels["palier.maturation"])
	svc.roleLabel = strings.TrimSpace(c.Labels["palier.role"])
	svc.ImageID = c.ImageID
	for _, m := range d.Mounts {
		switch {
		case !m.RW:
		case m.Type == "volume":
			svc.Mounts = append(svc.Mounts, Mount{Type: m.Type, Source: m.Name, Destination: m.Destination})
		case m.Type == "bind":
			svc.Mounts = append(svc.Mounts, Mount{Type: m.Type, Source: m.Source, Destination: m.Destination})
		}
	}
	return svc, nil
}

var containerPath = regexp.MustCompile(`/containers/([0-9a-f]{64})/`)

// selfID returns the ID of the container Palier runs in, read from the mounts Docker gives it, or "" outside a container.
func selfID() string {
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return ""
	}
	if m := containerPath.FindSubmatch(b); m != nil {
		return string(m[1])
	}
	return ""
}

// readDependsOn returns the depends_on of each service, and the services built on the machine rather than pulled.
func readDependsOn(files []string) (map[string][]string, map[string]bool, error) {
	deps, local := map[string][]string{}, map[string]bool{}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return deps, local, fmt.Errorf("reading Compose file: %w", err)
		}
		d, l, err := parseDependsOn(data)
		if err != nil {
			return deps, local, fmt.Errorf("%s: %w", f, err)
		}
		for s, list := range d {
			deps[s] = append(deps[s], list...)
		}
		for s := range l {
			local[s] = true
		}
	}
	return deps, local, nil
}

func parseDependsOn(data []byte) (map[string][]string, map[string]bool, error) {
	var doc struct {
		Services map[string]struct {
			DependsOn  yaml.Node `yaml:"depends_on"`
			Build      yaml.Node `yaml:"build"`
			PullPolicy string    `yaml:"pull_policy"`
		}
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, nil, err
	}
	deps, local := map[string][]string{}, map[string]bool{}
	for name, s := range doc.Services {
		if s.Build.Kind != 0 || s.PullPolicy == "never" || s.PullPolicy == "build" {
			local[name] = true
		}
		n := s.DependsOn
		step := 1
		if n.Kind == yaml.MappingNode {
			step = 2
		}
		for i := 0; i < len(n.Content); i += step {
			deps[name] = append(deps[name], n.Content[i].Value)
		}
	}
	return deps, local, nil
}

type dockerVolume struct {
	Name, Mountpoint string
	Labels           map[string]string
	UsageData        struct{ Size int64 }
}

var (
	volumeSizes   = map[string]int64{}
	volumeSizesMu sync.Mutex
)

// orphans gives each stack its volumes that no container mounts, and reports whether one of them has no known size yet.
func orphans(volumes []dockerVolume, mounted map[string]bool, stacks map[string]*Stack) bool {
	volumeSizesMu.Lock()
	defer volumeSizesMu.Unlock()
	unknown := false
	slices.SortFunc(volumes, func(a, b dockerVolume) int { return cmp.Compare(a.Name, b.Name) })
	for _, v := range volumes {
		st := stacks[v.Labels[labelProject]]
		if v.Labels[labelProject] == "" || st == nil || st.Observed || mounted[v.Name] {
			continue
		}
		size, known := volumeSizes[v.Name]
		if !known {
			size, unknown = -1, true
		}
		st.Unused = append(st.Unused, Volume{Name: v.Name, Mountpoint: v.Mountpoint, Size: size})
	}
	return unknown
}

// measure asks Docker once for the size of the volumes, kept afterwards: a volume nothing mounts does not change.
func measure(ctx context.Context, dc *docker.Client, stacks map[string]*Stack) {
	var df struct{ Volumes []dockerVolume }
	if dc.Get(ctx, "/system/df?type=volume", &df) != nil {
		return
	}
	volumeSizesMu.Lock()
	defer volumeSizesMu.Unlock()
	for _, v := range df.Volumes {
		volumeSizes[v.Name] = v.UsageData.Size
	}
	for _, st := range stacks {
		for i, v := range st.Unused {
			if size, ok := volumeSizes[v.Name]; ok {
				st.Unused[i].Size = size
			}
		}
	}
}

func assignRoles(st *Stack) {
	needed := map[string]bool{}
	for _, s := range st.Services {
		slices.Sort(s.DependsOn)
		s.DependsOn = slices.Compact(s.DependsOn)
		for _, d := range s.DependsOn {
			needed[d] = true
		}
	}
	for _, s := range st.Services {
		switch {
		case st.Observed:
			s.Role = RoleObserved
		case s.roleLabel == RoleApplication, s.roleLabel == RoleDependency:
			s.Role = s.roleLabel
		case needed[s.Name]:
			s.Role = RoleDependency
		default:
			s.Role = RoleApplication
		}
		if s.roleLabel != "" && !st.Observed && s.Role != s.roleLabel {
			st.Errors = append(st.Errors, fmt.Sprintf("label palier.role of %s: %q, expected application or dependency", s.Name, s.roleLabel))
		}
	}
}

const maxDigestChecks = 30

// resolve reads the version from the tag when no tag is more precise, else from the digest, else from the OCI label, else keeps the tag of a repository without versions.
func resolve(ctx context.Context, s *Service, ref registry.Ref, tags []string, reg *registry.Client) error {
	running, parsed := version.Parse(s.Tag)
	var candidates []version.V
	for _, t := range tags {
		if w, ok := version.Parse(t); ok && (parsed && running.Extends(w) || !parsed && !w.Dated()) {
			candidates = append(candidates, w)
		}
	}
	if parsed && len(candidates) == 0 {
		s.current, s.VersionSource, s.Version = running, "tag", running.Tag
		if len(s.digests) == 0 {
			return nil
		}
		same, err := serves(ctx, s, ref, s.Tag, reg)
		s.Republished = err == nil && !same
		return err
	}
	slices.SortFunc(candidates, func(a, b version.V) int {
		switch {
		case a.Less(b):
			return 1
		case b.Less(a):
			return -1
		}
		return 0
	})
	// shortcut: only the 30 highest candidates are compared by digest, enough unless the running image is far behind its moving tag.
	for _, w := range candidates[:min(len(candidates), maxDigestChecks)] {
		d, err := reg.Digest(ctx, ref, w.Tag)
		if err != nil {
			return err
		}
		if slices.Contains(s.digests, d) {
			s.current, s.VersionSource, s.Version = w, "digest", w.Tag
			return nil
		}
	}
	for _, d := range s.digests {
		if a, err := reg.AnnotatedVersion(ctx, ref, d); err == nil {
			if v, ok := version.Parse(a); ok {
				s.current, s.VersionSource, s.Version = v, "annotation", v.Tag
				return nil
			}
		}
	}
	if v, ok := version.Parse(s.labelVersion); ok {
		s.current, s.VersionSource, s.Version = v, "label", v.Tag
		return nil
	}
	if !parsed && len(candidates) == 0 && len(s.digests) > 0 {
		s.VersionSource, s.Version = "image", s.Tag
		return nil
	}
	return fmt.Errorf("running version unknown: tag %q is not a precise version, no precise registry tag has its digest, and neither the registry nor the image gives org.opencontainers.image.version", s.Tag)
}

// serves reports whether the registry gives tag the image the service runs.
func serves(ctx context.Context, s *Service, ref registry.Ref, tag string, reg *registry.Client) (bool, error) {
	d, err := reg.Digest(ctx, ref, tag)
	if err != nil || slices.Contains(s.digests, d) {
		return err == nil, err
	}
	platforms, err := reg.PlatformDigests(ctx, ref, d)
	return slices.ContainsFunc(platforms, func(p string) bool { return slices.Contains(s.digests, p) }), err
}

// newerImage offers, for a repository without versions, the other image its running tag now names, else latest when built later.
func newerImage(ctx context.Context, s *Service, ref registry.Ref, tags []string, reg *registry.Client, maturation time.Duration) error {
	target := s.Tag
	same, err := serves(ctx, s, ref, s.Tag, reg)
	if err == nil && same && s.Tag != "latest" && slices.Contains(tags, "latest") {
		target = "latest"
		if same, err = serves(ctx, s, ref, target, reg); err == nil && !same {
			var running, last time.Time
			if running, err = reg.Created(ctx, ref, s.Tag); err == nil {
				last, err = reg.Created(ctx, ref, target)
			}
			same = !last.After(running)
		}
	}
	if err != nil || same {
		return err
	}
	created, err := reg.Created(ctx, ref, target)
	if err != nil {
		return err
	}
	r := Release{Tag: target, Pushed: created}
	if time.Since(created) < maturation {
		s.Maturing = append(s.Maturing, r)
	} else {
		s.Available = append(s.Available, r)
	}
	return nil
}

// Detect fills the newer versions of every service, holding back those pushed less than maturation ago.
func Detect(ctx context.Context, stacks []*Stack, reg *registry.Client, nc *notes.Client, maturation time.Duration) {
	var wg sync.WaitGroup
	for _, st := range stacks {
		for _, s := range st.Services {
			wg.Go(func() {
				began := time.Now()
				detect(ctx, s, reg, nc, maturation)
				logDetected(st.Name, s, time.Since(began))
			})
		}
	}
	wg.Wait()
}

func logDetected(stack string, s *Service, took time.Duration) {
	var available []string
	for _, r := range s.Available {
		available = append(available, r.Tag)
	}
	attrs := []any{"stack", stack, "service", s.Name, "image", s.Image + ":" + s.Tag, "version", s.Version, "available", available,
		"maturing", len(s.Maturing), "notes", len(s.Notes), "advisories", len(s.Advisories), "duration", took.Round(time.Millisecond).String()}
	switch {
	case s.BuiltLocally:
		slog.Info("service built locally", attrs[:6]...)
	case s.NotInRegistry:
		slog.Warn("service not on Docker Hub", attrs[:6]...)
	case s.DetectionError != "":
		slog.Warn("service detection failed", append(attrs, "error", s.DetectionError)...)
	case s.NotesError != "":
		slog.Warn("service detected without all its notes", append(attrs, "error", s.NotesError)...)
	default:
		slog.Info("service detected", attrs...)
	}
}

func detect(ctx context.Context, s *Service, reg *registry.Client, nc *notes.Client, maturation time.Duration) {
	if s.BuiltLocally {
		return
	}
	if d, err := time.ParseDuration(s.Maturation); err == nil && d >= 0 {
		maturation = d
	}
	ref := registry.ParseRef(s.Image + ":" + s.Tag)
	tags, err := reg.Tags(ctx, ref)
	var refused *registry.StatusError
	if errors.As(err, &refused) && (refused.Code == 401 || refused.Code == 403 || refused.Code == 404) {
		// Docker Hub answers alike, with or without credentials, for a private repository and for a name that only exists on this machine.
		if ref.Domain == "docker.io" {
			s.BuiltLocally = strings.HasPrefix(ref.Repo, "library/")
			s.NotInRegistry = !s.BuiltLocally
			return
		}
		s.RegistryRefused = true
		cause := "no credentials for " + ref.Domain + " in the Docker configuration of Palier"
		if reg.UsesCredentials(ref.Domain) {
			cause = "the credentials for " + ref.Domain + " are refused or do not give access to " + ref.Repo
		}
		s.DetectionError = fmt.Sprintf("%s refuses to list the tags of %s (%d): %s. %s", ref.Domain, ref.Repo, refused.Code, cause, err)
		return
	}
	if err != nil {
		s.DetectionError = err.Error()
		return
	}
	if err := resolve(ctx, s, ref, tags, reg); err != nil {
		s.DetectionError = err.Error()
		return
	}
	if s.VersionSource == "image" {
		if err := newerImage(ctx, s, ref, tags, reg, maturation); err != nil {
			s.DetectionError = err.Error()
		}
		return
	}
	newer := version.Newer(s.current, tags)
	repo := notes.Repo(s.Source)
	if repo != "" {
		list, err := nc.Advisories(ctx, repo)
		if err != nil {
			s.NotesError = err.Error()
		}
		for _, a := range list {
			if a.Affects(s.current) {
				s.Advisories = append(s.Advisories, a)
				s.Notes = append(s.Notes, notes.Note{URL: a.URL, Published: a.Published, Body: a.Body})
			}
		}
	}
	fixed, urgent := notes.FixedFrom(s.Advisories, s.current)
	if repo != "" && len(newer) > 0 {
		releases, err := nc.Releases(ctx, repo, s.current)
		if err != nil {
			s.NotesError = strings.TrimPrefix(s.NotesError+" ; "+err.Error(), " ; ")
		}
		last := newer[len(newer)-1]
		for _, n := range releases {
			if v, ok := version.Parse(strings.TrimPrefix(n.Tag, "v")); ok && !notes.Less(last, v) {
				s.Notes = append(s.Notes, n)
			}
		}
	}
	if card := catalog.For(s.Image); card != nil {
		for _, ex := range card.Excerpts {
			s.Notes = append(s.Notes, notes.Note{URL: ex.URL, Body: ex.Text})
		}
	}
	for i := range s.Notes {
		var removed []string
		s.Notes[i].Body, removed = notes.Clean(s.Notes[i].Body)
		for _, r := range removed {
			s.Hidden = append(s.Hidden, cmp.Or(s.Notes[i].Tag, "documentation")+": "+r)
		}
	}
	for _, v := range newer {
		pushed, err := reg.Pushed(ctx, ref, v.Tag)
		if err != nil {
			s.DetectionError = err.Error()
		}
		for _, n := range s.Notes {
			if notes.Same(n.Tag, v) && !n.Published.IsZero() {
				pushed = n.Published
			}
		}
		r := Release{Tag: v.Tag, Pushed: pushed}
		if !pushed.IsZero() && time.Since(pushed) < maturation && !(urgent && !notes.Less(v, fixed)) {
			s.Maturing = append(s.Maturing, r)
		} else {
			s.Available = append(s.Available, r)
		}
	}
}
