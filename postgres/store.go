// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"database/sql"
	"sync"
	"time"

	"github.com/hmdsefi/tenure"
)

var _ tenure.NameChecker = (*Store)(nil)

// Store keeps the sessions, shard records and slots of one group in PostgreSQL. Create one with
// NewStore; the zero value is not usable. A Store is safe for concurrent use, and any number of
// Stores, in any number of processes, may share one group.
type Store struct {
	config

	// now is the Store's monotonic clock, which paces GC only. Tests replace it.
	now func() time.Time

	// mu guards the fields below it.
	mu sync.Mutex
	// sessions holds what the Store knows of each holder's session (session.go).
	sessions map[string]*session
	// lastGC is when the Store last deleted expired session rows, zero before the first time.
	lastGC time.Time
}

// NewStore returns a Store that keeps group in db, whose search_path must reach the tables of
// Schema. It runs no statement and never fails: when db is nil, group is not a valid name or an
// option is invalid, every method of the Store returns an error that describes the first of
// these problems, in that order, with options in argument order.
func NewStore(db *sql.DB, group string, opts ...Option) *Store {
	return &Store{config: newConfig(db, group, opts), now: time.Now, sessions: map[string]*session{}}
}

// CheckNames returns the Store's configuration error, if any. Otherwise it returns an error for
// the first space, in order, that the Store cannot hold, and then for a member ID it cannot
// hold. It runs no statement.
func (s *Store) CheckNames(spaces []string, member string) error {
	return checkNames(s.err, spaces, member)
}
