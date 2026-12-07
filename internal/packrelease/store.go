// SPDX-License-Identifier: GPL-3.0-or-later

// Package packrelease implements atomic, generation-based publication of
// batches of SQLite data packs.
//
// The problem it solves: the Scribe client lists available packs through
// GET /packs/sqlite/list and then downloads individual files through
// GET /packs/sqlite/<name>.sqlite. When an external refresh process writes
// files directly into the served directory (truncating and replacing files
// one by one), the two endpoints independently read the same mutable
// directory and can observe different points of the refresh window: a list
// can expose a brand-new file name while a download still reads the previous
// content (or a half-written file).
//
// The solution is a single publication state shared by both endpoints:
//
//   - A publisher assembles a complete batch inside an invisible staging
//     directory. Nothing in staging is ever served.
//   - Commit validates the batch (safe names, regular non-empty files,
//     optional exact file set / checksums), writes a manifest and moves the
//     batch into an immutable generation directory with one atomic rename.
//   - The current generation is selected by a single pointer that is persisted
//     with an atomic file rename and published in-process through an
//     atomic.Pointer[Release]. The pointer swap is the linearization point:
//     every request resolves exactly one immutable Release snapshot.
//   - List and download both read the file set from that same Release. A
//     download opens the generation file and streams the open handle, so a
//     switch that happens mid-transfer cannot change the bytes of the
//     response; the pinned generation directory is never mutated or removed.
//
// A failed commit (validation error or injected switch failure) leaves the
// previous Release untouched: the old generation keeps serving, the failed
// batch never reaches the pointer or the list, and the store remains usable
// for subsequent commits and requests.
package packrelease

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ManifestName is the per-generation manifest file stored next to the packs.
const ManifestName = "release.json"

// PointerName is the atomic pointer file at the store root.
const PointerName = "current.json"

// GenerationsDir holds immutable, fully published generations.
const GenerationsDir = "generations"

// StagingDir holds batches that are still being assembled.
const StagingDir = "staging"

// ManifestFormatVersion is the supported manifest format version.
const ManifestFormatVersion = 1

// Sentinel errors returned by the store and the HTTP handler.
var (
	// ErrNotFound means the requested pack is not part of the current release.
	ErrNotFound = errors.New("pack not found in current release")
	// ErrInvalidName means a pack name failed the safety rules.
	ErrInvalidName = errors.New("invalid pack file name")
	// ErrInvalidBatch means a staged batch failed validation.
	ErrInvalidBatch = errors.New("invalid pack batch")
	// ErrNoPacks means a batch contains no publishable SQLite files.
	ErrNoPacks = errors.New("batch contains no .sqlite files")
	// ErrSwitchAborted wraps a failure injected (or raised) during the switch.
	ErrSwitchAborted = errors.New("release switch aborted")
)

// File describes one pack file inside a Release manifest.
type File struct {
	// Name is the base file name, e.g. "ENLanguageData.sqlite".
	Name string `json:"name"`
	// Size is the file size in bytes at commit time.
	Size int64 `json:"size"`
	// SHA256 is the hex-encoded SHA-256 digest of the committed bytes.
	SHA256 string `json:"sha256,omitempty"`
}

// Manifest is the immutable description of one published generation.
type Manifest struct {
	// FormatVersion is the manifest format version.
	FormatVersion int `json:"formatVersion"`
	// ID is the unique generation identifier.
	ID string `json:"id"`
	// CreatedAt is when the generation was committed.
	CreatedAt time.Time `json:"createdAt"`
	// Files is the sorted, complete set of pack files in the generation.
	Files []File `json:"files"`
}

// pointerFile is the on-disk current-generation pointer.
type pointerFile struct {
	ID          string    `json:"id"`
	PublishedAt time.Time `json:"publishedAt"`
}

// Release is an immutable snapshot of one published generation.
//
// A Release value (and the directory it points at) is never modified after
// publication. Request handlers keep a Release for the whole duration of a
// request, which pins both the visible file set and the generation bytes.
type Release struct {
	manifest Manifest
	dir      string
	legacy   bool
}

// ID returns the generation identifier.
func (r *Release) ID() string { return r.manifest.ID }

// Dir returns the absolute directory containing the generation's files.
func (r *Release) Dir() string { return r.dir }

// Legacy reports whether the release was adopted from a pre-existing loose
// directory instead of being produced through the staging/commit flow.
func (r *Release) Legacy() bool { return r.legacy }

// Manifest returns a copy of the release manifest.
func (r *Release) Manifest() Manifest {
	m := r.manifest
	m.Files = append([]File(nil), r.manifest.Files...)
	return m
}

// Files returns a copy of the release's pack file descriptors, sorted by name.
func (r *Release) Files() []File {
	return append([]File(nil), r.manifest.Files...)
}

// FileNames returns the sorted pack file names visible for this release.
// The returned slice is always non-nil so JSON encoding yields [].
func (r *Release) FileNames() []string {
	names := make([]string, 0, len(r.manifest.Files))
	for _, f := range r.manifest.Files {
		names = append(names, f.Name)
	}
	return names
}

// Has reports whether the release contains a pack with the given base name.
func (r *Release) Has(name string) bool {
	for _, f := range r.manifest.Files {
		if f.Name == name {
			return true
		}
	}
	return false
}

// Open opens the named pack file from this immutable generation.
//
// The name must be a safe base name and must belong to the release's
// manifest; the returned file handle is pinned to this generation's inode,
// so streaming it after a later switch still yields exactly these bytes.
func (r *Release) Open(name string) (*os.File, os.FileInfo, error) {
	if !SafePackName(name) {
		return nil, nil, fmt.Errorf("%w: %q", ErrInvalidName, name)
	}
	if !r.Has(name) {
		return nil, nil, fmt.Errorf("%w: %q", ErrNotFound, name)
	}

	path := filepath.Join(r.dir, name)
	// Defense in depth: never escape the generation directory even if the
	// name checks above are bypassed by a platform-specific path quirk.
	if rel, err := filepath.Rel(r.dir, path); err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return nil, nil, fmt.Errorf("%w: %q", ErrInvalidName, name)
	}

	f, err := os.Open(path) //nolint:gosec // name is validated and joined inside the generation dir
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, fmt.Errorf("%w: %q", ErrNotFound, name)
		}
		return nil, nil, err
	}

	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if info.IsDir() {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%w: %q", ErrNotFound, name)
	}
	return f, info, nil
}

// SafePackName reports whether name is a plain, non-traversing .sqlite base
// file name.
func SafePackName(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	if !strings.HasSuffix(name, ".sqlite") {
		return false
	}
	if strings.ContainsAny(name, `/\`) {
		return false
	}
	if strings.Contains(name, "..") {
		return false
	}
	// Reject control characters and names that are not ordinary file names.
	for _, r := range name {
		if r < 0x20 {
			return false
		}
	}
	return true
}

// SafeGenerationID reports whether id is usable as a single path component.
func SafeGenerationID(id string) bool {
	if id == "" || len(id) > 128 || id == "." || id == ".." {
		return false
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-' || r == '_' || r == '.':
		default:
			return false
		}
	}
	return true
}

// Store is the shared publication state used by the list and download
// handlers. A Store is safe for concurrent use.
type Store struct {
	root string

	// commitMu serializes batch commits so two publishers cannot interleave
	// their pointer swaps. Request reads never take this lock.
	commitMu sync.Mutex

	// current is the single shared publication snapshot.
	current atomic.Pointer[Release]

	// seq is a process-local monotonic counter for generated generation IDs.
	seq atomic.Uint64

	now func() time.Time

	// Filesystem operations are fields (rather than direct os calls) so tests
	// can inject failures without touching the real filesystem semantics.
	renameAll func(oldpath, newpath string) error
	removeAll func(path string) error
	writeFile func(path string, data []byte, perm os.FileMode) error
	readFile  func(path string) ([]byte, error)
	mkdirAll  func(path string, perm os.FileMode) error
	readDir   func(path string) ([]os.DirEntry, error)

	// pointerErr holds a non-fatal problem loading the persisted pointer at
	// construction time; Current may still be populated by legacy adoption.
	pointerErr error
}

// StoreOption configures a Store.
type StoreOption func(*Store)

// withClock overrides the clock used for manifest timestamps and generated IDs.
func withClock(now func() time.Time) StoreOption {
	return func(s *Store) { s.now = now }
}

// NewStore opens (and creates) the release store rooted at root.
//
// The root layout is:
//
//	root/
//	  current.json          atomic pointer to the active generation
//	  generations/<id>/     immutable complete batches + release.json
//	  staging/<batch-id>/   batches being assembled (invisible to clients)
//
// A missing pointer is normal for a fresh store; the caller may adopt an
// existing loose pack directory via AdoptLegacy as a compatibility fallback.
func NewStore(root string, opts ...StoreOption) (*Store, error) {
	s := &Store{
		root:      root,
		now:       time.Now,
		renameAll: os.Rename,
		removeAll: os.RemoveAll,
		writeFile: os.WriteFile,
		readFile:  os.ReadFile,
		mkdirAll:  os.MkdirAll,
		readDir:   os.ReadDir,
	}
	for _, opt := range opts {
		opt(s)
	}

	if err := s.mkdirAll(filepath.Join(root, GenerationsDir), 0o700); err != nil {
		return nil, fmt.Errorf("create generations directory: %w", err)
	}
	if err := s.mkdirAll(filepath.Join(root, StagingDir), 0o700); err != nil {
		return nil, fmt.Errorf("create staging directory: %w", err)
	}

	if data, err := s.readFile(filepath.Join(root, PointerName)); err == nil {
		var pointer pointerFile
		if jsonErr := json.Unmarshal(data, &pointer); jsonErr != nil {
			s.pointerErr = fmt.Errorf("parse %s: %w", PointerName, jsonErr)
		} else if !SafeGenerationID(pointer.ID) {
			s.pointerErr = fmt.Errorf("invalid generation id in %s: %q", PointerName, pointer.ID)
		} else if rel, loadErr := s.loadRelease(pointer.ID); loadErr != nil {
			s.pointerErr = loadErr
		} else {
			s.current.Store(rel)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		s.pointerErr = fmt.Errorf("read %s: %w", PointerName, err)
	}

	return s, nil
}

// Root returns the store root directory.
func (s *Store) Root() string { return s.root }

// Current returns the active release snapshot, or nil if no release is
// published yet. It is lock-free and safe to call concurrently.
func (s *Store) Current() *Release { return s.current.Load() }

// Reload re-reads the persisted current pointer and swaps the in-memory
// snapshot when it points at a new, fully materialized generation.
//
// This is the handoff point for an external publisher process: the refresh
// flow commits a batch through its own Store (or the packpublish CLI), and
// the long-running server calls Reload (or Watch) to observe the atomic
// pointer rename. If the pointer is unchanged Reload is a no-op; if the
// referenced generation cannot be loaded, the current release is kept and
// the error is returned so a bad publish can never take down serving.
func (s *Store) Reload() error {
	data, err := s.readFile(filepath.Join(s.root, PointerName))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil // no pointer yet; keep any legacy/adopted release
		}
		return fmt.Errorf("read current pointer: %w", err)
	}

	var pointer pointerFile
	if err := json.Unmarshal(data, &pointer); err != nil {
		return fmt.Errorf("parse %s: %w", PointerName, err)
	}
	if !SafeGenerationID(pointer.ID) {
		return fmt.Errorf("invalid generation id in %s: %q", PointerName, pointer.ID)
	}

	if current := s.current.Load(); current != nil && current.ID() == pointer.ID {
		return nil
	}

	rel, err := s.loadRelease(pointer.ID)
	if err != nil {
		// Keep serving the previous snapshot; do not advance to a broken
		// generation. The publisher's atomic protocol should make this
		// unreachable, but the guard makes the server resilient anyway.
		return err
	}
	s.current.Store(rel)
	return nil
}

// Watch polls the pointer file at interval until ctx is canceled, reloading
// the current release whenever the external publisher performs a switch.
// It blocks; call it in a goroutine. Polling is used instead of filesystem
// events so behavior is identical on Linux, macOS and Windows and remains
// deterministic in tests.
func (s *Store) Watch(ctx context.Context, interval time.Duration, onError func(error)) {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.Reload(); err != nil && onError != nil {
				onError(err)
			}
		}
	}
}

// SetCurrent installs an in-memory current release without changing the
// persisted pointer. It is intended for the legacy-directory bootstrap.
func (s *Store) SetCurrent(rel *Release) { s.current.Store(rel) }

// PointerLoadError returns any error encountered while loading the persisted
// pointer at startup.
func (s *Store) PointerLoadError() error { return s.pointerErr }

// loadRelease rebuilds a Release snapshot from a published generation.
func (s *Store) loadRelease(id string) (*Release, error) {
	dir := filepath.Join(s.root, GenerationsDir, id)
	data, err := s.readFile(filepath.Join(dir, ManifestName))
	if err != nil {
		return nil, fmt.Errorf("read manifest for generation %q: %w", id, err)
	}
	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("parse manifest for generation %q: %w", id, err)
	}
	if manifest.ID != id {
		return nil, fmt.Errorf("manifest id %q does not match directory %q", manifest.ID, id)
	}
	for _, f := range manifest.Files {
		if !SafePackName(f.Name) {
			return nil, fmt.Errorf("manifest for generation %q contains unsafe name %q", id, f.Name)
		}
		if _, err := os.Stat(filepath.Join(dir, f.Name)); err != nil {
			return nil, fmt.Errorf("generation %q is missing %s: %w", id, f.Name, err)
		}
	}
	return &Release{manifest: manifest, dir: dir}, nil
}

// AdoptLegacy makes an existing directory of loose .sqlite files the current
// release without moving or modifying it and without writing a pointer.
//
// It is the compatibility bridge for deployments that still receive packs via
// the old copy-into-sqlite-directory flow. The adopted release is served with
// the same shared snapshot semantics; once a batch is committed through the
// store, the persisted pointer takes precedence on future starts.
func (s *Store) AdoptLegacy(dir, id string) (*Release, error) {
	if id == "" {
		id = "legacy"
	}
	if !SafeGenerationID(id) {
		return nil, fmt.Errorf("%w: legacy id %q", ErrInvalidBatch, id)
	}
	entries, err := s.readDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read legacy pack directory %s: %w", dir, err)
	}

	files := make([]File, 0)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !SafePackName(name) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, fmt.Errorf("stat %s: %w", name, err)
		}
		files = append(files, File{Name: name, Size: info.Size()})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })

	rel := &Release{
		manifest: Manifest{
			FormatVersion: ManifestFormatVersion,
			ID:            id,
			CreatedAt:     s.now().UTC(),
			Files:         files,
		},
		dir:    dir,
		legacy: true,
	}
	s.current.Store(rel)
	return rel, nil
}

// Batch is a staged, not-yet-published pack batch.
type Batch struct {
	store *Store
	id    string
	dir   string
}

// ID returns the batch / future generation identifier.
func (b *Batch) ID() string { return b.id }

// Dir returns the staging directory the publisher should write complete files
// into. The directory is private to the batch and never served directly.
func (b *Batch) Dir() string { return b.dir }

// WriteFile writes one pack file into the batch staging directory.
//
// It is a convenience for samples, tests and small publishers; production
// refresh flows can write (or copy) files directly into Dir with their usual
// tools and then call Commit.
func (b *Batch) WriteFile(name string, content []byte) error {
	if !SafePackName(name) {
		return fmt.Errorf("%w: %q", ErrInvalidName, name)
	}
	path := filepath.Join(b.dir, name)
	if err := b.store.mkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return b.store.writeFile(path, content, 0o600)
}

// AddFromDirectory copies every regular *.sqlite file from srcDir into the
// batch staging directory. It returns the number of files copied. Files are
// copied completely before Commit is called, so a source directory still
// being refreshed never reaches the visible generation.
func (b *Batch) AddFromDirectory(srcDir string) (int, error) {
	entries, err := b.store.readDir(srcDir)
	if err != nil {
		return 0, fmt.Errorf("read source directory %s: %w", srcDir, err)
	}

	copied := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !SafePackName(name) {
			continue
		}
		src := filepath.Join(srcDir, name)
		dst := filepath.Join(b.dir, name)
		if err := copyFile(src, dst); err != nil {
			return copied, fmt.Errorf("copy %s: %w", name, err)
		}
		copied++
	}
	if copied == 0 {
		return 0, fmt.Errorf("%w: no .sqlite files in %s", ErrNoPacks, srcDir)
	}
	return copied, nil
}

// copyFile copies a file completely (content + permissions bits).
func copyFile(src, dst string) error {
	in, err := os.Open(src) //nolint:gosec // src comes from the caller-controlled batch source directory
	if err != nil {
		return err
	}
	defer in.Close()

	info, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm()) //nolint:gosec // dst is inside the private staging dir
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return nil
}

// BeginBatch creates a new staging batch. If id is empty a unique generation
// id is generated. The same id may be reused only for a fresh batch after a
// failed commit cleaned up its materials.
func (s *Store) BeginBatch(id string) (*Batch, error) {
	if id == "" {
		seq := s.seq.Add(1)
		id = fmt.Sprintf("%s-%04d", s.now().UTC().Format("20060102T150405Z"), seq)
		if suffix, err := randomSuffix(4); err == nil {
			id += "-" + suffix
		}
	}
	if !SafeGenerationID(id) {
		return nil, fmt.Errorf("%w: batch id %q", ErrInvalidBatch, id)
	}

	dir := filepath.Join(s.root, StagingDir, id)
	if err := s.mkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create staging batch %q: %w", id, err)
	}
	return &Batch{store: s, id: id, dir: dir}, nil
}

func randomSuffix(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// CommitOptions controls a batch commit.
type CommitOptions struct {
	// ExpectedFiles, when non-nil, requires the committed file set to equal
	// exactly these names (order-independent). This lets an external publisher
	// enforce that the whole intended batch is present before the switch.
	ExpectedFiles []string

	// BeforePointerSwitch, when set, is invoked after the generation directory
	// and manifest are fully materialized but before the current pointer is
	// swapped. Returning an error aborts the switch and rolls the new
	// generation back, leaving the previous release active. It is primarily
	// used to inject switch failures in tests and for last-moment hooks.
	BeforePointerSwitch func(release *Release) error
}

// Commit validates and atomically publishes the staged batch.
//
// On success the store's current snapshot becomes the new release and both
// list and download requests observe it immediately. On any failure the
// previous release remains active and the error is returned; the store keeps
// serving and accepting further commits.
func (s *Store) Commit(b *Batch, opts CommitOptions) (*Release, error) {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	if b == nil || b.store != s {
		return nil, fmt.Errorf("%w: batch does not belong to this store", ErrInvalidBatch)
	}

	files, err := s.stagedFiles(b.dir)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, ErrNoPacks
	}

	if opts.ExpectedFiles != nil {
		if err := checkExpectedFiles(files, opts.ExpectedFiles); err != nil {
			return nil, err
		}
	}

	manifest := Manifest{
		FormatVersion: ManifestFormatVersion,
		ID:            b.id,
		CreatedAt:     s.now().UTC(),
		Files:         files,
	}

	// The manifest is written inside the invisible staging directory before
	// the atomic move, so a generation directory never appears without it.
	manifestData, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode manifest: %w", err)
	}
	if err := s.writeFile(filepath.Join(b.dir, ManifestName), manifestData, 0o600); err != nil {
		return nil, fmt.Errorf("write manifest: %w", err)
	}

	genDir := filepath.Join(s.root, GenerationsDir, b.id)
	// staging/<id> and generations/ are siblings under root, so this rename
	// is atomic on both Linux and Windows and moves the complete batch at once.
	if err := s.renameAll(b.dir, genDir); err != nil {
		return nil, fmt.Errorf("materialize generation %q: %w", b.id, err)
	}

	rel := &Release{manifest: manifest, dir: genDir}

	// Failure injection / last-chance hook before the visibility switch.
	if opts.BeforePointerSwitch != nil {
		if hookErr := opts.BeforePointerSwitch(rel); hookErr != nil {
			_ = s.removeAll(genDir) // best-effort rollback of the orphaned generation
			return nil, fmt.Errorf("%w: %v", ErrSwitchAborted, hookErr)
		}
	}

	pointer := pointerFile{ID: b.id, PublishedAt: manifest.CreatedAt}
	if err := s.writePointer(pointer); err != nil {
		// The pointer did not move; remove the orphaned new generation so no
		// unreferenced batch lingers in generations/.
		_ = s.removeAll(genDir)
		return nil, err
	}

	// The atomic in-memory swap is the request-visible linearization point.
	s.current.Store(rel)
	return rel, nil
}

// stagedFiles validates and describes the .sqlite files in a staging dir.
func (s *Store) stagedFiles(stageDir string) ([]File, error) {
	entries, err := s.readDir(stageDir)
	if err != nil {
		return nil, fmt.Errorf("%w: read staging directory: %v", ErrInvalidBatch, err)
	}

	files := make([]File, 0)
	for _, entry := range entries {
		name := entry.Name()
		if name == ManifestName {
			continue
		}
		if entry.IsDir() {
			// Subdirectories inside a batch are not pack files; reject them
			// rather than silently ignoring potentially incomplete output.
			return nil, fmt.Errorf("%w: unexpected directory %q in batch", ErrInvalidBatch, name)
		}
		if !strings.HasSuffix(name, ".sqlite") {
			// Temporary/auxiliary files (e.g. "EN.sqlite.tmp") are ignored;
			// only finished .sqlite files are part of the batch.
			continue
		}
		if !SafePackName(name) {
			return nil, fmt.Errorf("%w: unsafe pack name %q", ErrInvalidBatch, name)
		}

		info, err := entry.Info()
		if err != nil {
			return nil, fmt.Errorf("%w: stat %s: %v", ErrInvalidBatch, name, err)
		}
		if info.Size() == 0 {
			return nil, fmt.Errorf("%w: pack %q is empty (possibly still being written)", ErrInvalidBatch, name)
		}

		digest, err := hashFile(filepath.Join(stageDir, name))
		if err != nil {
			return nil, fmt.Errorf("%w: checksum %s: %v", ErrInvalidBatch, name, err)
		}
		files = append(files, File{Name: name, Size: info.Size(), SHA256: digest})
	}

	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	return files, nil
}

func checkExpectedFiles(got []File, expected []string) error {
	want := make(map[string]struct{}, len(expected))
	for _, name := range expected {
		if !SafePackName(name) {
			return fmt.Errorf("%w: expected file %q is not a safe pack name", ErrInvalidBatch, name)
		}
		want[name] = struct{}{}
	}
	have := make(map[string]struct{}, len(got))
	for _, f := range got {
		have[f.Name] = struct{}{}
	}
	var missing, extra []string
	for name := range want {
		if _, ok := have[name]; !ok {
			missing = append(missing, name)
		}
	}
	for name := range have {
		if _, ok := want[name]; !ok {
			extra = append(extra, name)
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	if len(missing) == 0 && len(extra) == 0 {
		return nil
	}
	return fmt.Errorf("%w: batch file set mismatch (missing=%v extra=%v)", ErrInvalidBatch, missing, extra)
}

// writePointer atomically replaces current.json via a temp file + rename.
func (s *Store) writePointer(pointer pointerFile) error {
	data, err := json.MarshalIndent(pointer, "", "  ")
	if err != nil {
		return fmt.Errorf("encode pointer: %w", err)
	}

	pointerPath := filepath.Join(s.root, PointerName)
	tmpPath := filepath.Join(s.root, fmt.Sprintf(".%s.tmp-%d", PointerName, s.seq.Add(1)))

	// A few retries make the atomic replace resilient to brief Windows
	// sharing violations (antivirus/indexer) without changing semantics.
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if err := s.writeFile(tmpPath, data, 0o600); err != nil {
			lastErr = fmt.Errorf("write pointer temp file: %w", err)
			continue
		}
		if err := s.renameAll(tmpPath, pointerPath); err != nil {
			lastErr = fmt.Errorf("atomic pointer switch: %w", err)
			continue
		}
		return nil
	}
	_ = s.removeAll(tmpPath)
	return fmt.Errorf("%w: %v", ErrSwitchAborted, lastErr)
}

func hashFile(path string) (string, error) {
	f, err := os.Open(path) //nolint:gosec // path is a validated staged pack file
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// Publish is a convenience one-shot flow used by the publisher CLI and samples:
// it begins a batch, copies all .sqlite files from srcDir, validates the
// optional expected set and commits atomically.
func (s *Store) Publish(id, srcDir string, opts CommitOptions) (*Release, error) {
	batch, err := s.BeginBatch(id)
	if err != nil {
		return nil, err
	}
	if _, err := batch.AddFromDirectory(srcDir); err != nil {
		_ = s.removeAll(batch.Dir())
		return nil, err
	}
	rel, err := s.Commit(batch, opts)
	if err != nil {
		// Commit already cleans materialized generations on switch failure;
		// remove a still-staged batch on validation failure.
		_ = s.removeAll(batch.Dir())
		return nil, err
	}
	return rel, nil
}
