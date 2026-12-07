// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
)

var _ tenure.NameChecker = (*Store)(nil)

// Store keeps the sessions, shard records and slots of one group in etcd, under the group's key
// prefix. Create one with NewStore; the zero value is not usable. A Store is safe for concurrent
// use, and any number of Stores, in any number of processes, may share one prefix.
type Store struct {
	config

	// now is the Store's monotonic clock, which times sessions (session.go). Tests replace it.
	now func() time.Time

	// mu guards the fields below it. It is never held during a request.
	mu sync.Mutex
	// sessions holds what the Store knows of each holder's session (session.go).
	sessions map[string]*session
	// warned holds, by key, the latest revision at which WatchHolders logged the key as skipped
	// (holders.go).
	warned map[string]int64
}

// NewStore returns a Store that keeps the group whose keys begin with prefix followed by "/".
// Every request goes through the KV, Lease and Watcher fields of client, read at the time of the
// request. NewStore sends no request and never fails: when client is nil, prefix is not a valid
// prefix or an option is invalid, every method of the Store returns an error that describes the
// first of these problems, in that order, with options in argument order.
//
// A prefix is 1 to 1024 bytes of valid UTF-8 without a zero byte that does not end with "/". The
// prefixes of two groups in one etcd cluster must differ, and neither may begin with the other
// followed by "/".
func NewStore(client *clientv3.Client, prefix string, opts ...Option) *Store {
	return &Store{config: newConfig(client, prefix, opts), now: time.Now, sessions: map[string]*session{},
		warned: map[string]int64{}}
}

// CheckNames returns the Store's configuration error, if any. Otherwise it returns an error for
// the first space, in order, that the Store cannot hold, and then for a member ID it cannot
// hold. It sends no request.
func (s *Store) CheckNames(spaces []string, member string) error {
	return checkNames(s.err, spaces, member)
}
