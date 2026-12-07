/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"context"
	"encoding/base64"
	"net"
	"sync"
	"time"

	"github.com/go-ldap/ldap/v3"
	"github.com/longsleep/rndm"

	"github.com/libregraph/idm/pkg/ldapserver"
)

const (
	// defaultSearchPagingIdleTimeout is how long a paging session is kept
	// around while no request owns it. Between two page requests the
	// delivery pump is blocked handing over the next entry; this timer is
	// what bounds that wait. Once it fires, the registry entry and the
	// background pump are both torn down.
	defaultSearchPagingIdleTimeout = 5 * time.Minute

	// defaultSearchPagingDeliveryTimeout bounds a single receive while a
	// request is actively consuming a page. It only exists as a safety
	// valve against a wedged pump; a timeout does not destroy the session,
	// it releases it so the client may retry the same cookie.
	defaultSearchPagingDeliveryTimeout = 60 * time.Second
)

// pagingRegistry keeps track of all live search paging sessions. A single
// mutex protects the map together with the mutable ownership state of every
// session, which makes acquiring, releasing and tearing down a session atomic.
type pagingRegistry struct {
	mu              sync.Mutex
	sessions        map[string]*searchPagingSession
	idleTimeout     time.Duration
	deliveryTimeout time.Duration
}

func newPagingRegistry(idleTimeout time.Duration) *pagingRegistry {
	if idleTimeout <= 0 {
		idleTimeout = defaultSearchPagingIdleTimeout
	}
	return &pagingRegistry{
		sessions:        make(map[string]*searchPagingSession),
		idleTimeout:     idleTimeout,
		deliveryTimeout: defaultSearchPagingDeliveryTimeout,
	}
}

// deliveryWait returns the timeout for a single receive from a page.
func (reg *pagingRegistry) deliveryWait() time.Duration {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.deliveryTimeout <= 0 {
		return defaultSearchPagingDeliveryTimeout
	}
	return reg.deliveryTimeout
}

func (reg *pagingRegistry) count() int {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	return len(reg.sessions)
}

// searchPagingSession is the server side state of one paged search. It owns
// the delivery channel (s.ch) and the goroutine feeding it (the pump).
//
// A session is exclusively owned by at most one in-flight search request at
// any point in time. The owner may hand a not yet consumed entry over to the
// next request via s.pending.
type searchPagingSession struct {
	cookie string
	conn   net.Conn
	ch     chan *ldifEntry
	cancel context.CancelFunc
	done   chan struct{}

	// pending is an entry that was read past the end of a full page so that
	// we can tell whether more results exist without losing it. Only the
	// current owner (or the next owner after a hand-over synchronized by
	// reg.mu) reads or writes it. delivered counts entries returned by all
	// pages of this session so far.
	pending   *ldap.Entry
	delivered uint32

	// The following fields are guarded by pagingRegistry.mu.
	inUse     bool
	closed    bool
	idleTimer *time.Timer
}

// finishLocked marks the session as terminated and removes it from the
// registry. The caller must hold reg.mu. It does not stop the pump; that is
// done by the caller after releasing the lock.
func (reg *pagingRegistry) finishLocked(s *searchPagingSession) {
	s.closed = true
	s.inUse = false
	if current, ok := reg.sessions[s.cookie]; ok && current == s {
		delete(reg.sessions, s.cookie)
	}
	if s.idleTimer != nil {
		s.idleTimer.Stop()
	}
}

// startSearchPagingSession creates a new paging session, registers it and
// starts its delivery pump. The calling request owns the returned session.
func (h *ldifHandler) startSearchPagingSession(conn net.Conn, searchReq *ldap.SearchRequest, indexFilter [][]string) (*searchPagingSession, error) {
	ctx, cancel := context.WithCancel(h.ctx)

	reg := h.pagings
	reg.mu.Lock()
	var cookie string
	for {
		cookie = base64.RawStdEncoding.EncodeToString(rndm.GenerateRandomBytes(8))
		if _, exists := reg.sessions[cookie]; !exists {
			break
		}
	}
	s := &searchPagingSession{
		cookie: cookie,
		conn:   conn,
		ch:     make(chan *ldifEntry),
		cancel: cancel,
		done:   make(chan struct{}),
		inUse:  true,
	}
	reg.sessions[cookie] = s
	reg.mu.Unlock()

	h.logger.WithField("paging_cookie", cookie).Debugln("ldap search paging session created")
	go h.searchPagedEntriesPump(ctx, h.load(), s, searchReq, indexFilter)
	return s, nil
}

// resumeSearchPagingSession claims an existing session for the calling
// request. A cookie that is currently owned by another in-flight request is
// rejected with LDAPResultBusy; an unknown or expired cookie is rejected with
// LDAPResultUnwillingToPerform. Neither rejection touches the live session.
func (h *ldifHandler) resumeSearchPagingSession(cookie string) (*searchPagingSession, ldapserver.LDAPResultCode) {
	reg := h.pagings
	reg.mu.Lock()
	defer reg.mu.Unlock()

	s, ok := reg.sessions[cookie]
	if !ok || s.closed {
		return nil, ldap.LDAPResultUnwillingToPerform
	}
	if s.inUse {
		return nil, ldap.LDAPResultBusy
	}
	s.inUse = true
	if s.idleTimer != nil {
		s.idleTimer.Stop()
	}
	return s, ldap.LDAPResultSuccess
}

// abandonSearchPagingSession ends an idle session (PagingSize 0 with a
// cookie). It refuses to disturb a session owned by another request and
// treats an unknown cookie as an already satisfied abandon.
func (h *ldifHandler) abandonSearchPagingSession(cookie string) ldapserver.LDAPResultCode {
	reg := h.pagings
	reg.mu.Lock()
	s, ok := reg.sessions[cookie]
	if !ok {
		reg.mu.Unlock()
		h.logger.WithField("paging_cookie", cookie).Debugln("ldap search paging abandon for unknown cookie")
		return ldap.LDAPResultSuccess
	}
	if s.inUse {
		reg.mu.Unlock()
		return ldap.LDAPResultBusy
	}
	reg.finishLocked(s)
	reg.mu.Unlock()

	h.logger.WithField("paging_cookie", cookie).Debugln("ldap search paging session abandoned")
	s.cancel()
	<-s.done
	return ldap.LDAPResultSuccess
}

// releaseSearchPagingSession gives up ownership but keeps the session and its
// pump alive so the next page request can continue. The idle timer is armed
// only while nobody owns the session.
func (h *ldifHandler) releaseSearchPagingSession(s *searchPagingSession) {
	reg := h.pagings
	reg.mu.Lock()
	defer reg.mu.Unlock()

	if s.closed || !s.inUse {
		return
	}
	s.inUse = false
	if current, ok := reg.sessions[s.cookie]; !ok || current != s {
		return
	}
	if s.idleTimer == nil {
		s.idleTimer = time.AfterFunc(reg.idleTimeout, func() {
			h.expireSearchPagingSession(s)
		})
	} else {
		s.idleTimer.Reset(reg.idleTimeout)
	}
}

// expireSearchPagingSession is invoked by the idle timer. It only tears the
// session down if it is still registered and not owned by a request.
func (h *ldifHandler) expireSearchPagingSession(s *searchPagingSession) {
	reg := h.pagings
	reg.mu.Lock()
	if s.closed || s.inUse || reg.sessions[s.cookie] != s {
		reg.mu.Unlock()
		return
	}
	reg.finishLocked(s)
	reg.mu.Unlock()

	h.logger.WithField("paging_cookie", s.cookie).Warnln("ldap search paging session idle timeout")
	s.cancel()
	<-s.done
}

// endSearchPagingSession terminates the session and waits until its pump has
// stopped. When it returns, the registry entry is gone and the pump can no
// longer write to the delivery channel.
func (h *ldifHandler) endSearchPagingSession(s *searchPagingSession) {
	reg := h.pagings
	reg.mu.Lock()
	if s.closed {
		reg.mu.Unlock()
		return
	}
	reg.finishLocked(s)
	reg.mu.Unlock()

	h.logger.WithField("paging_cookie", s.cookie).Debugln("ldap search paging session ended")
	s.cancel()
	<-s.done
}

// endSearchPagingSessionsForConn terminates all sessions belonging to a
// connection. It is called when the connection is closed or the client
// disconnects, so no session outlives its connection.
func (h *ldifHandler) endSearchPagingSessionsForConn(conn net.Conn) {
	reg := h.pagings
	var ended []*searchPagingSession

	reg.mu.Lock()
	for _, s := range reg.sessions {
		if s.conn == conn && !s.closed {
			reg.finishLocked(s)
			ended = append(ended, s)
		}
	}
	reg.mu.Unlock()

	for _, s := range ended {
		h.logger.WithField("paging_cookie", s.cookie).Debugln("ldap search paging session closed with connection")
		s.cancel()
		<-s.done
	}
}

// searchPagedEntriesPump delivers entries to the session channel until the
// search is exhausted or the session context is canceled. The pump ends
// exactly once, and only after it has stopped can the channel be closed.
func (h *ldifHandler) searchPagedEntriesPump(ctx context.Context, current *ldifMemoryValue, s *searchPagingSession, searchReq *ldap.SearchRequest, indexFilter [][]string) {
	defer close(s.done)
	defer func() {
		close(s.ch)
		h.logger.WithField("paging_cookie", s.cookie).Debugln("ldap search paging pump ended")
	}()

	h.walkSearchEntries(current, searchReq, indexFilter, func(entry *ldifEntry) bool {
		select {
		case s.ch <- entry:
			return true
		case <-ctx.Done():
			h.logger.WithField("paging_cookie", s.cookie).Warnln("ldap search paging pump context done")
			return false
		}
	})
}
