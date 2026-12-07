// Package store implements a sharded concurrent in-memory key-value store with
// support for multiple data types, TTL-based expiration, and persistence.
//
// Concurrency model:
//   - The store is partitioned into 16 shards; each shard protects its map with
//     an independent sync.RWMutex. This design reduces lock contention under
//     high concurrency compared to a single global lock.
//   - Keys are assigned to shards using the FNV-1a 32-bit hash of the key
//     modulo NumShards.
//   - Expired keys are removed via a combination of lazy deletion on access
//     (Get, Incr) and a background active expiry goroutine that samples keys
//     in each shard.
//
// Persistence:
//   - RDB snapshots write the entire dataset to a custom binary file.
//   - AOF journaling logs every mutating command in RESP format.
package store

import (
	"bytes"
	"fmt"
	"hash/fnv"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/hoangNguyenDev3/kache/resp"
)

// Exported error values returned by Store operations.
var (
	ErrKeyNotFound = fmt.Errorf("key not found")
	ErrKeyExpired  = fmt.Errorf("key expired")
	ErrWrongType   = fmt.Errorf("wrong type")
	ErrWrongNode   = fmt.Errorf("wrong node")
)

// NumShards is the number of shards in the store.
const NumShards = 16

// Entry represents a value stored in the database with an optional expiration time.
type Entry struct {
	Value     interface{}
	ExpiresAt *time.Time
}

// Shard holds a portion of the data store protected by its own RWMutex.
type Shard struct {
	data map[string]*Entry
	mu   sync.RWMutex
}

// Store represents a sharded concurrent in-memory key-value store.
// It supports strings, hashes, lists, TTL-based expiration, atomic
// increment, and optional AOF/RDB persistence.
type Store struct {
	shards [NumShards]*Shard
	aof    *AOFWriter
	config *StoreConfig
	done   chan struct{}
	rdbMu  sync.Mutex
	aofMu  sync.Mutex

	// aofStateMu guards the AOF writer pointer and the rewrite buffer. It
	// serializes AOF logging, writer swaps, and rewrite bookkeeping so that
	// no write command issued during an AOF rewrite can be lost.
	aofStateMu sync.Mutex
	rewriting  bool
	rewriteBuf [][]string

	// replaying suppresses AOF logging while a persistence file is being
	// replayed (the replayed commands are not themselves new operations).
	replaying bool

	stopOnce sync.Once
}

// StoreConfig holds configuration for the store, including persistence paths
// and the interval between active expiry garbage-collection passes.
type StoreConfig struct {
	AOFPath    string
	RDBPath    string
	GCInterval time.Duration
}

// New creates and initializes a new Store with the given configuration.
// It allocates NumShards shards and starts a background active expiry
// goroutine when config is nil or GCInterval is non-negative.
func New(config *StoreConfig) *Store {
	s := &Store{
		config: config,
		done:   make(chan struct{}),
	}

	for i := 0; i < NumShards; i++ {
		s.shards[i] = &Shard{
			data: make(map[string]*Entry),
		}
	}

	if config == nil || config.GCInterval >= 0 {
		s.startGC()
	}

	return s
}

// getShard returns the shard for a given key using FNV-1a hashing.
// The hash is computed over the raw key bytes and reduced modulo NumShards
// to select the target shard. This keeps related keys colocated and
// distributes load evenly across shards.
func (s *Store) getShard(key string) *Shard {
	h := fnv.New32a()
	h.Write([]byte(key))
	hashValue := h.Sum32()
	return s.shards[hashValue%NumShards]
}

func (s *Store) logAOF(cmd []string) {
	s.aofStateMu.Lock()
	defer s.aofStateMu.Unlock()

	if s.replaying {
		// Commands executed as part of replaying an existing persistence file
		// must not be re-appended to the log.
		return
	}
	if s.aof == nil {
		return
	}
	if s.rewriting {
		// A rewrite is in progress: buffer the command so it can be appended
		// to the new AOF once the snapshot has been swapped in.
		buffered := make([]string, len(cmd))
		copy(buffered, cmd)
		s.rewriteBuf = append(s.rewriteBuf, buffered)
		return
	}
	if err := s.aof.LogOperation(cmd); err != nil {
		slog.Error("failed to log aof operation", "command", cmd, "error", err)
	}
}

// Set stores a key with the given value and optional expiry time.
// It is safe for concurrent use by multiple goroutines.
func (s *Store) Set(key string, value interface{}, expiry *time.Time) error {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	shard.data[key] = &Entry{
		Value:     value,
		ExpiresAt: expiry,
	}

	s.logSet(key, value, expiry)

	return nil
}

// logSet appends a SET followed by an absolute expiry (if any) to the AOF.
// Expiry is recorded as an absolute millisecond timestamp (PEXPIREAT) rather
// than as a relative number of seconds, so replaying the log after a restart
// cannot revive a key whose expiry moment has already passed.
func (s *Store) logSet(key string, value interface{}, expiry *time.Time) {
	s.logAOF([]string{"SET", key, fmt.Sprintf("%v", value)})
	if expiry != nil {
		s.logExpiry(key, *expiry)
	}
}

// logExpiry records an absolute expiration deadline for key.
func (s *Store) logExpiry(key string, expiry time.Time) {
	s.logAOF([]string{"PEXPIREAT", key, strconv.FormatInt(expiry.UnixMilli(), 10)})
}

// Get retrieves the value associated with key.
// It performs lazy deletion: if the key has expired, Get reports it as
// expired (which callers treat as "not found") and reaps the entry so that
// it no longer occupies memory.
// It is safe for concurrent use by multiple goroutines.
func (s *Store) Get(key string) (interface{}, error) {
	shard := s.getShard(key)

	shard.mu.RLock()
	entry, ok := shard.data[key]
	if !ok {
		shard.mu.RUnlock()
		return nil, ErrKeyNotFound
	}
	if !isExpired(entry.ExpiresAt) {
		value := entry.Value
		shard.mu.RUnlock()
		return value, nil
	}
	shard.mu.RUnlock()

	// The key has expired. Take the write lock and delete it lazily, but only
	// if it is still the very same expired entry (a concurrent SET may have
	// replaced it in the meantime).
	shard.mu.Lock()
	if current, ok := shard.data[key]; ok && current == entry {
		delete(shard.data, key)
	}
	shard.mu.Unlock()

	return nil, ErrKeyExpired
}

// Incr atomically increments the numeric value stored at key by one.
// If the key does not exist, it is initialized to 1. The operation is
// performed under the shard's write lock so it is safe for concurrent use.
func (s *Store) Incr(key string) (int64, error) {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	// Get existing value
	entry, ok := shard.data[key]
	if !ok {
		// Key doesn't exist, initialize to 0
		shard.data[key] = &Entry{
			Value:     int64(1),
			ExpiresAt: nil,
		}

		s.logAOF([]string{"INCR", key})

		return 1, nil
	}

	// Check expiry
	if isExpired(entry.ExpiresAt) {
		shard.data[key] = &Entry{
			Value:     int64(1),
			ExpiresAt: nil,
		}

		s.logAOF([]string{"INCR", key})

		return 1, nil
	}

	// Check type and increment
	switch v := entry.Value.(type) {
	case int64:
		newVal := v + 1
		entry.Value = newVal

		s.logAOF([]string{"INCR", key})

		return newVal, nil
	case int:
		newVal := int64(v) + 1
		entry.Value = newVal

		s.logAOF([]string{"INCR", key})

		return newVal, nil
	case string:
		// Try to parse as integer
		var intVal int64
		if _, err := fmt.Sscanf(v, "%d", &intVal); err != nil {
			return 0, ErrWrongType
		}
		newVal := intVal + 1
		entry.Value = newVal

		s.logAOF([]string{"INCR", key})

		return newVal, nil
	default:
		return 0, ErrWrongType
	}
}

// Del deletes one or more keys and returns the number of keys removed.
// Each key is locked individually at the shard level; the operation is
// safe for concurrent use by multiple goroutines.
func (s *Store) Del(keys ...string) (int, error) {
	count := 0
	for _, key := range keys {
		shard := s.getShard(key)
		shard.mu.Lock()
		if entry, ok := shard.data[key]; ok {
			// An already-expired key is logically absent; deleting it is a no-op
			// from the client's point of view.
			if !isExpired(entry.ExpiresAt) {
				count++
			}
			delete(shard.data, key)

			s.logAOF([]string{"DEL", key})
		}
		shard.mu.Unlock()
	}
	return count, nil
}

// Expire sets a TTL on an existing key. It returns true if the timeout
// was set, or false if the key does not exist (including when it has
// already expired).
func (s *Store) Expire(key string, duration time.Duration) bool {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.data[key]
	if !ok || isExpired(entry.ExpiresAt) {
		return false
	}

	expiresAt := time.Now().Add(duration)
	entry.ExpiresAt = &expiresAt
	s.logExpiry(key, expiresAt)
	return true
}

// Exists reports whether key is present and not expired. Expired keys are
// treated exactly like missing ones.
func (s *Store) Exists(key string) bool {
	shard := s.getShard(key)
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	entry, ok := shard.data[key]
	return ok && !isExpired(entry.ExpiresAt)
}

// ExpireAt sets an absolute expiry on an existing, non-expired key. If the
// deadline is already in the past the key is removed instead. It returns true
// if an expiry was applied.
func (s *Store) ExpireAt(key string, deadline time.Time) bool {
	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	entry, ok := shard.data[key]
	if !ok || isExpired(entry.ExpiresAt) {
		return false
	}

	if !time.Now().Before(deadline) {
		delete(shard.data, key)
		return false
	}

	t := deadline
	entry.ExpiresAt = &t
	s.logExpiry(key, t)
	return true
}

// TTL returns the remaining time to live of a key.
// It returns -2s if the key does not exist (or has already expired),
// -1s if the key exists but has no expiry, and a positive duration otherwise.
func (s *Store) TTL(key string) time.Duration {
	shard := s.getShard(key)
	shard.mu.RLock()
	defer shard.mu.RUnlock()

	entry, ok := shard.data[key]
	if !ok || isExpired(entry.ExpiresAt) {
		return -2 * time.Second // Key does not exist / no longer exists
	}

	if entry.ExpiresAt == nil {
		return -1 * time.Second // Key exists but has no expiry
	}

	return time.Until(*entry.ExpiresAt)
}

// Keys returns all non-expired keys in the store.
// The pattern argument is currently reserved; all keys are returned.
// It is safe for concurrent use because it acquires a read lock on
// each shard while iterating. Expired keys are never included.
func (s *Store) Keys(pattern string) []string {
	keys := make([]string, 0)

	for _, shard := range s.shards {
		shard.mu.RLock()
		for k, entry := range shard.data {
			// Check expiry
			if isExpired(entry.ExpiresAt) {
				continue
			}
			keys = append(keys, k)
		}
		shard.mu.RUnlock()
	}

	return keys
}

// GC scans all shards and removes expired keys, returning the number
// of keys deleted. It acquires a write lock on each shard sequentially.
func (s *Store) GC() int {
	now := time.Now()
	removed := 0

	for _, shard := range s.shards {
		shard.mu.Lock()
		for key, entry := range shard.data {
			if isExpiredAt(entry.ExpiresAt, now) {
				delete(shard.data, key)
				removed++
			}
		}
		shard.mu.Unlock()
	}

	return removed
}

// isExpired checks if an entry has expired
func isExpired(expiresAt *time.Time) bool {
	return expiresAt != nil && !time.Now().Before(*expiresAt)
}

// isExpiredAt reports whether the entry has expired as of the given instant.
func isExpiredAt(expiresAt *time.Time, now time.Time) bool {
	return expiresAt != nil && !now.Before(*expiresAt)
}

func (s *Store) startGC() {
	interval := 100 * time.Millisecond
	if s.config != nil && s.config.GCInterval > 0 {
		interval = s.config.GCInterval
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-s.done:
				return
			case <-ticker.C:
				s.activeExpiry()
			}
		}
	}()
}

func (s *Store) activeExpiry() {
	for i := 0; i < NumShards; i++ {
		shard := s.shards[i]
		for {
			shard.mu.Lock()
			// Collect up to 20 keys that have expiry set
			sampled := 0
			expired := 0
			now := time.Now()
			for key, entry := range shard.data {
				if entry.ExpiresAt != nil {
					sampled++
					if isExpiredAt(entry.ExpiresAt, now) {
						delete(shard.data, key)
						expired++
					}
				}
				if sampled >= 20 {
					break
				}
			}
			shard.mu.Unlock()

			// If less than 25% expired, move to next shard
			if sampled == 0 || float64(expired)/float64(sampled) < 0.25 {
				break
			}
			// Otherwise repeat this shard immediately
		}
	}
}

// Stop signals background goroutines to exit and closes the AOF writer.
// It is safe to call Stop multiple times; subsequent calls are no-ops. It
// waits for any in-flight rewrite so the writer is never closed underneath
// a rewrite that is still swapping files.
func (s *Store) Stop() {
	s.stopOnce.Do(func() {
		close(s.done)

		// Wait for any in-flight rewrite (including a background one) to
		// finish before closing the writer.
		s.aofMu.Lock()
		defer s.aofMu.Unlock()

		s.aofStateMu.Lock()
		aof := s.aof
		s.aof = nil
		s.aofStateMu.Unlock()

		if aof != nil {
			if err := aof.Close(); err != nil {
				slog.Error("failed to close aof", "error", err)
			}
		}
	})
}

// SaveRDBBackground launches SaveRDB in a background goroutine.
// If a save is already in progress, the call is ignored.
func (s *Store) SaveRDBBackground() {
	go func() {
		if !s.rdbMu.TryLock() {
			return
		}
		defer s.rdbMu.Unlock()
		if s.config != nil && s.config.RDBPath != "" {
			if err := s.SaveRDB(s.config.RDBPath); err != nil {
				slog.Error("background rdb save failed", "error", err)
			}
		}
	}()
}

// RewriteAOF creates a new, compacted AOF file from the current dataset.
// It writes a temporary file, syncs it to disk, then atomically replaces the
// old AOF file via os.Rename.
//
// Concurrency: a consistent point-in-time snapshot is captured while every
// shard is write-locked. The rewrite flag is armed before those locks are
// released, so every mutating command issued after the snapshot cut is
// buffered instead of being appended to the soon-to-be-discarded file. Once
// the new file has been swapped in, the buffered commands are appended to it;
// writes issued after the rewrite still replay correctly.
//
// Failure handling: the old AOF is only closed after the temporary file has
// been fully written, synced, and successfully renamed. If anything fails
// before the rename, the temporary file is removed, the existing AOF is left
// usable, and the buffered commands are flushed to it.
func (s *Store) RewriteAOF() error {
	// Serialize all rewrites. RewriteAOFBackground calls rewriteAOF while
	// already holding this lock, so it must not re-enter here.
	s.aofMu.Lock()
	defer s.aofMu.Unlock()
	return s.rewriteAOF()
}

func (s *Store) rewriteAOF() error {
	s.aofStateMu.Lock()
	aof := s.aof
	if aof == nil || s.rewriting {
		s.aofStateMu.Unlock()
		return nil
	}
	s.aofStateMu.Unlock()

	// Capture a consistent snapshot of the entire dataset. LockAll serializes
	// against every mutating command; such commands log their AOF record
	// before releasing their shard lock, so once LockAll returns no logAOF
	// call is in flight and the snapshot exactly matches the live log.
	s.LockAll()

	s.aofStateMu.Lock()
	if s.aof != aof {
		// The AOF was disabled or replaced while waiting for the locks.
		s.aofStateMu.Unlock()
		s.UnlockAll()
		return nil
	}
	s.rewriting = true
	s.rewriteBuf = nil
	s.aofStateMu.Unlock()

	var buf bytes.Buffer
	snapErr := s.writeSnapshotLocked(&buf)
	s.UnlockAll()

	if snapErr != nil {
		s.endRewrite()
		return snapErr
	}

	// Ensure the rewrite flag is always cleared. On failure the buffered
	// commands are appended to the still-current AOF before the flag is
	// released, so no command is dropped.
	defer s.endRewrite()

	tmpPath := aof.Filename() + ".tmp"

	// The snapshot was built in memory. Write it to a temporary file, fsync
	// it, then atomically rename it over the live AOF.
	f, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("failed to create temp AOF file: %w", err)
	}

	if _, err := f.Write(buf.Bytes()); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("failed to write temp AOF file: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("failed to sync temp AOF file: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("failed to close temp AOF file: %w", err)
	}

	// Swap the new file in and reopen it. The state lock is held across the
	// close/rename/reopen sequence so no concurrent log write can hit the
	// old writer after it has been closed.
	s.aofStateMu.Lock()

	// discardTemp removes the temporary replacement; the live AOF path is
	// left untouched so the existing log remains the source of truth.
	discardTemp := func() {
		_ = os.Remove(tmpPath)
	}

	if err := aof.Close(); err != nil {
		// The old writer could not be flushed/closed. Its on-disk contents are
		// still whatever was durably appended before this rewrite, so reopen
		// it and record any buffered commands there rather than losing them.
		discardTemp()
		s.reopenAfterFailure(aof)
		return fmt.Errorf("failed to close current AOF: %w", err)
	}

	if err := os.Rename(tmpPath, aof.Filename()); err != nil {
		// The old file has been closed but is intact on disk. Reopen it so
		// subsequent writes keep working, and flush buffered commands to it.
		discardTemp()
		s.reopenAfterFailure(aof)
		return fmt.Errorf("failed to rename temp AOF file: %w", err)
	}

	newAof, err := NewAOFWriter(aof.Filename(), aof.FsyncPolicy())
	if err != nil {
		// The compacted file is now at the live path; buffered commands cannot
		// be appended, so surface the error. The on-disk log is complete for
		// everything captured in the snapshot.
		s.aof = nil
		s.rewriting = false
		s.rewriteBuf = nil
		s.aofStateMu.Unlock()
		return fmt.Errorf("failed to reopen AOF file: %w", err)
	}
	s.aof = newAof

	// Append the commands buffered during the rewrite onto the new file
	// before releasing the lock, so they appear in the log in order.
	buffered := s.rewriteBuf
	s.rewriteBuf = nil
	for _, cmd := range buffered {
		if err := s.aof.LogOperation(cmd); err != nil {
			slog.Error("failed to append buffered command after aof rewrite", "command", cmd, "error", err)
		}
	}
	s.rewriting = false
	s.aofStateMu.Unlock()

	return nil
}

// reopenAfterFailure reopens the existing AOF file after a rewrite aborted
// before the atomic rename, then flushes any commands buffered during the
// attempt. It must be called with aofStateMu held; it releases the lock.
func (s *Store) reopenAfterFailure(old *AOFWriter) {
	if reopened, err := NewAOFWriter(old.Filename(), old.FsyncPolicy()); err == nil {
		s.aof = reopened
	} else {
		slog.Error("failed to reopen AOF after failed rewrite", "error", err)
		s.aof = nil
	}

	buffered := s.rewriteBuf
	s.rewriteBuf = nil
	s.rewriting = false
	if s.aof != nil {
		for _, cmd := range buffered {
			if err := s.aof.LogOperation(cmd); err != nil {
				slog.Error("failed to append buffered command after failed aof rewrite", "command", cmd, "error", err)
			}
		}
	}
	s.aofStateMu.Unlock()
}

// endRewrite clears the rewrite flag, flushing any commands that are still
// buffered to the current AOF so none are lost.
func (s *Store) endRewrite() {
	s.aofStateMu.Lock()
	defer s.aofStateMu.Unlock()

	if !s.rewriting {
		return
	}
	buffered := s.rewriteBuf
	s.rewriteBuf = nil
	s.rewriting = false

	if s.aof == nil {
		return
	}
	for _, cmd := range buffered {
		if err := s.aof.LogOperation(cmd); err != nil {
			slog.Error("failed to append buffered command after aborted aof rewrite", "command", cmd, "error", err)
		}
	}
}

// writeSnapshotLocked serializes the current, non-expired dataset as a
// sequence of RESP commands. The caller must hold every shard's write lock
// (see LockAll). Expired keys are never written. Expiries are emitted as
// absolute PEXPIREAT deadlines so that replaying the log at a later time
// cannot resurrect a key whose deadline has already passed.
func (s *Store) writeSnapshotLocked(buf *bytes.Buffer) error {
	for _, shard := range s.shards {
		for key, entry := range shard.data {
			if isExpired(entry.ExpiresAt) {
				continue
			}
			if err := writeEntryCommands(buf, key, entry); err != nil {
				return err
			}
		}
	}
	return nil
}

func writeEntryCommands(buf *bytes.Buffer, key string, entry *Entry) error {
	switch v := entry.Value.(type) {
	case string:
		buf.Write(resp.FormatCommand([]string{"SET", key, v}))
	case int64:
		buf.Write(resp.FormatCommand([]string{"SET", key, strconv.FormatInt(v, 10)}))
	case *Hash:
		fields := v.GetFields()
		for field, val := range fields {
			buf.Write(resp.FormatCommand([]string{"HSET", key, field, val}))
		}
	case *List:
		elements := v.GetElements()
		if len(elements) > 0 {
			cmd := append([]string{"RPUSH", key}, elements...)
			buf.Write(resp.FormatCommand(cmd))
		}
	}
	if entry.ExpiresAt != nil {
		buf.Write(resp.FormatCommand([]string{"PEXPIREAT", key, strconv.FormatInt(entry.ExpiresAt.UnixMilli(), 10)}))
	}
	return nil
}

// RewriteAOFBackground launches RewriteAOF in a background goroutine.
// If a rewrite is already in progress, the call is ignored.
func (s *Store) RewriteAOFBackground() {
	go func() {
		if !s.aofMu.TryLock() {
			return
		}
		defer s.aofMu.Unlock()
		if err := s.rewriteAOF(); err != nil {
			slog.Error("background aof rewrite failed", "error", err)
		}
	}()
}

// LockAll acquires a write lock on every shard in ascending order.
// It is used internally to provide atomicity for MULTI/EXEC transactions.
func (s *Store) LockAll() {
	for i := 0; i < NumShards; i++ {
		s.shards[i].mu.Lock()
	}
}

// UnlockAll releases the write lock on every shard in descending order.
// It must be paired with a prior LockAll call.
func (s *Store) UnlockAll() {
	for i := NumShards - 1; i >= 0; i-- {
		s.shards[i].mu.Unlock()
	}
}
