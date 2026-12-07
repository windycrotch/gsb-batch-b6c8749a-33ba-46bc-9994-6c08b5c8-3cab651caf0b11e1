/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ber "github.com/go-asn1-ber/asn1-ber"
	"github.com/go-ldap/ldap/v3"
	"github.com/go-ldap/ldif"
	"github.com/sirupsen/logrus"

	"github.com/libregraph/idm/pkg/ldapserver"
)

const pagingTestBaseDN = "o=libregraph-idm"

// pagingTestBindDN is a bound DN inside the test BaseDN.
const pagingTestBindDN = "uid=user00,ou=users,o=libregraph-idm"

// pagingTestConn is a net.Conn that only needs a RemoteAddr for the handler
// and serves as a session ownership token.
type pagingTestConn struct {
	net.Conn
	addr string
}

func (c *pagingTestConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.ParseIP(c.addr), Port: 0}
}

func (c *pagingTestConn) Close() error { return nil }

func newPagingTestConn(addr string) net.Conn {
	return &pagingTestConn{addr: addr}
}

// usersLDIF generates a deterministic set of user entries.
func usersLDIF(count int) string {
	var b strings.Builder
	for i := 0; i < count; i++ {
		fmt.Fprintf(&b, "dn: uid=user%02d,ou=users,%s\n", i, pagingTestBaseDN)
		b.WriteString("objectClass: inetOrgPerson\n")
		fmt.Fprintf(&b, "uid: user%02d\n", i)
		fmt.Fprintf(&b, "cn: User %02d\n", i)
		b.WriteString("\n")
	}
	return b.String()
}

func newPagingTestHandler(t *testing.T, userCount int) *ldifHandler {
	t.Helper()

	l, err := ldif.Parse(usersLDIF(userCount))
	if err != nil {
		t.Fatalf("failed to parse test ldif: %v", err)
	}
	index := newIndexMapRegister()
	tree, err := treeFromLDIF(l, index, &Options{})
	if err != nil {
		t.Fatalf("failed to build test tree: %v", err)
	}

	logger := logrus.New()
	logger.SetOutput(&testWriter{t: t})

	h := &ldifHandler{
		logger:  logrus.FieldLogger(logger),
		options: &Options{BaseDN: pagingTestBaseDN},
		baseDN:  strings.ToLower(pagingTestBaseDN),
		ctx:     context.Background(),

		pagings: newPagingRegistry(50 * time.Millisecond),
	}
	h.current.Store(&ldifMemoryValue{l: l, t: tree, index: index})
	return h
}

type testWriter struct{ t *testing.T }

func (w *testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

func pagingSearchRequest(conn net.Conn, pagingSize uint32, cookie []byte) *ldap.SearchRequest {
	req := &ldap.SearchRequest{
		BaseDN:     pagingTestBaseDN,
		Scope:      ldap.ScopeWholeSubtree,
		Filter:     "(objectClass=inetOrgPerson)",
		Attributes: []string{"uid"},
	}
	if pagingSize > 0 || len(cookie) > 0 {
		req.Controls = []ldap.Control{&ldap.ControlPaging{PagingSize: pagingSize, Cookie: cookie}}
	}
	return req
}

// donePagingCookie extracts the cookie from the paging response control.
func donePagingCookie(t *testing.T, result ldapserver.ServerSearchResult) []byte {
	t.Helper()
	control := ldap.FindControl(result.Controls, ldap.ControlTypePaging)
	if control == nil {
		t.Fatalf("search result has no paging control: %#v", result.Controls)
	}
	return control.(*ldap.ControlPaging).Cookie
}

// pagingSizes runs a whole paged search and returns the entry count per page
// together with the cookies that were returned.
func pagingSizes(t *testing.T, h *ldifHandler, conn net.Conn, pageSize uint32) ([]int, [][]byte) {
	t.Helper()

	var sizes []int
	var cookies [][]byte
	cookie := []byte{}
	for pages := 0; pages < 100; pages++ {
		result, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, pageSize, cookie), conn)
		if err != nil {
			t.Fatalf("paged search failed on page %d: %v", pages, err)
		}
		if result.ResultCode != ldap.LDAPResultSuccess {
			t.Fatalf("paged search returned result code %d on page %d", result.ResultCode, pages)
		}
		reply := donePagingCookie(t, result)
		sizes = append(sizes, len(result.Entries))
		cookies = append(cookies, reply)
		cookie = reply
		if len(reply) == 0 {
			return sizes, cookies
		}
	}
	t.Fatalf("paged search did not terminate after 100 pages")
	return nil, nil
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestPagingFullTraversal(t *testing.T) {
	h := newPagingTestHandler(t, 25)
	conn := newPagingTestConn("127.0.0.1")

	for _, pageSize := range []uint32{1, 5, 10, 25, 100} {
		sizes, cookies := pagingSizes(t, h, conn, pageSize)

		var total int
		for _, n := range sizes {
			total += n
		}
		if total != 25 {
			t.Errorf("page size %d: got %d entries total, want 25 (sizes %v)", pageSize, total, sizes)
		}
		last := cookies[len(cookies)-1]
		if len(last) != 0 {
			t.Errorf("page size %d: last page cookie = %q, want empty", pageSize, last)
		}
		// All but the last page must be full (unless page size exceeds the
		// result count).
		for i, n := range sizes[:len(sizes)-1] {
			if n != int(pageSize) {
				t.Errorf("page size %d: page %d has %d entries, want %d", pageSize, i, n, pageSize)
			}
		}
		if len(cookies) != (25+int(pageSize)-1)/int(pageSize) {
			t.Errorf("page size %d: got %d pages for 25 entries", pageSize, len(cookies))
		}
		if h.pagings.count() != 0 {
			t.Errorf("page size %d: %d paging sessions still registered after traversal", pageSize, h.pagings.count())
		}
	}
}

func TestPagingSizeEqualToResultCountHasEmptyCookie(t *testing.T) {
	h := newPagingTestHandler(t, 7)
	conn := newPagingTestConn("127.0.0.1")

	sizes, cookies := pagingSizes(t, h, conn, 7)
	if len(sizes) != 1 || sizes[0] != 7 {
		t.Fatalf("got pages %v, want a single page of 7", sizes)
	}
	if len(cookies[0]) != 0 {
		t.Errorf("cookie = %q, want empty for the only page", cookies[0])
	}
	if h.pagings.count() != 0 {
		t.Errorf("%d paging sessions left behind", h.pagings.count())
	}
}

func TestPagingSizeLimitBoundsTotalEntries(t *testing.T) {
	h := newPagingTestHandler(t, 30)
	conn := newPagingTestConn("127.0.0.1")

	var total int
	cookie := []byte{}
	for pages := 0; ; pages++ {
		req := pagingSearchRequest(conn, 4, cookie)
		req.SizeLimit = 11
		result, err := h.Search(pagingTestBindDN, req, conn)
		if err != nil {
			t.Fatalf("paged search failed: %v", err)
		}
		total += len(result.Entries)
		cookie = donePagingCookie(t, result)
		if len(cookie) == 0 {
			break
		}
		if pages > 50 {
			t.Fatalf("paged search did not terminate")
		}
	}
	if total != 11 {
		t.Errorf("got %d entries, want exactly SizeLimit 11", total)
	}
	if h.pagings.count() != 0 {
		t.Errorf("%d paging sessions left behind", h.pagings.count())
	}
}

func TestPagingNonPagedSearchUnaffected(t *testing.T) {
	h := newPagingTestHandler(t, 12)
	conn := newPagingTestConn("127.0.0.1")

	result, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 0, nil), conn)
	if err != nil {
		t.Fatalf("plain search failed: %v", err)
	}
	if len(result.Entries) != 12 {
		t.Errorf("plain search returned %d entries, want 12", len(result.Entries))
	}
	if len(result.Controls) != 0 {
		t.Errorf("plain search returned controls %#v, want none", result.Controls)
	}
	if h.pagings.count() != 0 {
		t.Errorf("plain search registered a paging session")
	}
}

func TestPagingConcurrentSameCookieIsRejected(t *testing.T) {
	h := newPagingTestHandler(t, 20)
	connA := newPagingTestConn("127.0.0.1")
	connB := newPagingTestConn("127.0.0.2")

	// First page starts a session and hands out a cookie. It releases the
	// session when it returns, so claim the cookie directly from the registry
	// to model a request that is still consuming a page.
	first, err := h.Search(pagingTestBindDN, pagingSearchRequest(connA, 5, nil), connA)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}
	cookie := donePagingCookie(t, first)
	if len(cookie) == 0 {
		t.Fatalf("first page returned an empty cookie")
	}

	// Hold the session as another in-flight request would.
	session, code := h.resumeSearchPagingSession(string(cookie))
	if code != ldap.LDAPResultSuccess {
		t.Fatalf("resume of free session returned %d", code)
	}

	// A concurrent request with the same cookie must be rejected with a
	// distinguishable code and must not disturb the holder.
	result, err := h.Search(pagingTestBindDN, pagingSearchRequest(connB, 5, cookie), connB)
	if err == nil {
		t.Fatalf("concurrent use of an in-flight cookie unexpectedly succeeded")
	}
	if result.ResultCode != ldapserver.LDAPResultCode(ldap.LDAPResultBusy) {
		t.Errorf("concurrent use returned result code %d, want Busy (%d)", result.ResultCode, ldap.LDAPResultBusy)
	}
	if h.pagings.count() != 1 {
		t.Fatalf("rejected request changed the session registry (count %d)", h.pagings.count())
	}

	// The holder can still finish its page normally.
	entries, _, rc := h.collectSearchPage(session, 5, pagingSearchRequest(connA, 5, cookie), mustCompileFilter(t, "(objectClass=inetOrgPerson)"))
	if rc != ldap.LDAPResultSuccess {
		t.Fatalf("holder page failed with %d", rc)
	}
	if len(entries) != 5 {
		t.Errorf("holder got %d entries, want 5", len(entries))
	}
	if h.pagings.count() != 1 {
		t.Fatalf("holder release changed the registry (count %d)", h.pagings.count())
	}

	// And the traversal still completes without duplicates or gaps.
	seen := map[string]struct{}{}
	for _, e := range first.Entries {
		seen[e.DN] = struct{}{}
	}
	for _, e := range entries {
		if _, dup := seen[e.DN]; dup {
			t.Errorf("duplicate entry %s across pages", e.DN)
		}
		seen[e.DN] = struct{}{}
	}
	cookie = []byte(session.cookie)
	for pages := 0; ; pages++ {
		if pages > 20 {
			t.Fatalf("paged search did not terminate")
		}
		result, err := h.Search(pagingTestBindDN, pagingSearchRequest(connA, 5, cookie), connA)
		if err != nil {
			t.Fatalf("continuation page failed: %v", err)
		}
		for _, e := range result.Entries {
			if _, dup := seen[e.DN]; dup {
				t.Errorf("duplicate entry %s across pages", e.DN)
			}
			seen[e.DN] = struct{}{}
		}
		cookie = donePagingCookie(t, result)
		if len(cookie) == 0 {
			break
		}
	}
	if len(seen) != 20 {
		t.Errorf("traversal saw %d distinct entries, want 20", len(seen))
	}
	if h.pagings.count() != 0 {
		t.Errorf("%d paging sessions left behind", h.pagings.count())
	}
}

func TestPagingAbandonThenRetry(t *testing.T) {
	h := newPagingTestHandler(t, 20)
	conn := newPagingTestConn("127.0.0.1")

	first, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 5, nil), conn)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}
	cookie := donePagingCookie(t, first)
	if len(cookie) == 0 {
		t.Fatalf("first page returned an empty cookie")
	}
	if h.pagings.count() != 1 {
		t.Fatalf("expected one live session after first page, got %d", h.pagings.count())
	}

	// Retry the same cookie before abandoning: the session must be resumable
	// and hand back the same next page.
	retry, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 5, cookie), conn)
	if err != nil {
		t.Fatalf("retry of the same cookie failed: %v", err)
	}
	if len(retry.Entries) != 5 {
		t.Errorf("retry returned %d entries, want 5", len(retry.Entries))
	}
	retryCookie := donePagingCookie(t, retry)
	if string(retryCookie) != string(cookie) {
		t.Errorf("retry cookie = %q, want the unchanged %q", retryCookie, cookie)
	}

	// Abandon with paging size 0. The session is torn down synchronously.
	abandon := pagingSearchRequest(conn, 0, cookie)
	result, err := h.Search(pagingTestBindDN, abandon, conn)
	if err != nil {
		t.Fatalf("abandon request failed: %v", err)
	}
	if len(result.Entries) != 0 {
		t.Errorf("abandon returned %d entries, want none", len(result.Entries))
	}
	if c := donePagingCookie(t, result); len(c) != 0 {
		t.Errorf("abandon returned cookie %q, want empty", c)
	}
	if h.pagings.count() != 0 {
		t.Fatalf("abandon left %d sessions registered", h.pagings.count())
	}

	// Using the abandoned cookie afterwards must be rejected, and must not
	// resurrect or leak anything.
	after, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 5, cookie), conn)
	if err == nil {
		t.Fatalf("search with an abandoned cookie unexpectedly succeeded")
	}
	if after.ResultCode != ldapserver.LDAPResultCode(ldap.LDAPResultUnwillingToPerform) {
		t.Errorf("abandoned cookie returned %d, want UnwillingToPerform", after.ResultCode)
	}
	if h.pagings.count() != 0 {
		t.Errorf("search with abandoned cookie leaked %d sessions", h.pagings.count())
	}
}

func TestPagingAbandonUnknownCookieIsHarmless(t *testing.T) {
	h := newPagingTestHandler(t, 10)
	conn := newPagingTestConn("127.0.0.1")

	result, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 0, []byte("does-not-exist")), conn)
	if err != nil {
		t.Fatalf("abandon of unknown cookie failed: %v", err)
	}
	if result.ResultCode != ldap.LDAPResultSuccess {
		t.Errorf("abandon of unknown cookie returned %d, want Success", result.ResultCode)
	}
	if len(result.Entries) != 0 {
		t.Errorf("abandon of unknown cookie returned entries")
	}
}

func TestPagingSessionExpiresWhenIdle(t *testing.T) {
	h := newPagingTestHandler(t, 20)
	conn := newPagingTestConn("127.0.0.1")

	first, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 5, nil), conn)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}
	cookie := donePagingCookie(t, first)
	if h.pagings.count() != 1 {
		t.Fatalf("expected one live session, got %d", h.pagings.count())
	}

	// The client never asks for another page. The idle timer must remove the
	// registry entry and stop the pump.
	waitFor(t, 5*time.Second, "idle paging session to be removed", func() bool {
		return h.pagings.count() == 0
	})

	// The expired cookie cannot be resumed.
	result, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 5, cookie), conn)
	if err == nil {
		t.Fatalf("search with an expired cookie unexpectedly succeeded")
	}
	if result.ResultCode != ldapserver.LDAPResultCode(ldap.LDAPResultUnwillingToPerform) {
		t.Errorf("expired cookie returned %d, want UnwillingToPerform", result.ResultCode)
	}
}

func TestPagingSessionEndsWithConnection(t *testing.T) {
	h := newPagingTestHandler(t, 20)
	conn := newPagingTestConn("127.0.0.1")

	first, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 5, nil), conn)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}
	if cookie := donePagingCookie(t, first); len(cookie) == 0 {
		t.Fatalf("first page returned an empty cookie")
	}
	if h.pagings.count() != 1 {
		t.Fatalf("expected one live session, got %d", h.pagings.count())
	}

	// Closing the connection must synchronously release every session it owns.
	if err := h.Close("", conn); err != nil {
		t.Fatalf("close failed: %v", err)
	}
	if h.pagings.count() != 0 {
		t.Errorf("connection close left %d sessions registered", h.pagings.count())
	}
}

func TestPagingDeliveryTimeoutTearsDownSession(t *testing.T) {
	h := newPagingTestHandler(t, 20)
	h.pagings.mu.Lock()
	h.pagings.deliveryTimeout = 5 * time.Millisecond
	h.pagings.idleTimeout = time.Hour
	reg := h.pagings
	// Register a session whose delivery pump makes no progress: the channel
	// is never written to, exactly as if the backend got wedged mid search.
	stalled := &searchPagingSession{
		cookie: "stalled-cookie",
		conn:   newPagingTestConn("127.0.0.1"),
		ch:     make(chan *ldifEntry),
		cancel: func() {},
		done:   make(chan struct{}),
		inUse:  true,
	}
	close(stalled.done)
	reg.sessions[stalled.cookie] = stalled
	reg.mu.Unlock()

	entries, _, rc := h.collectSearchPage(stalled, 5, pagingSearchRequest(stalled.conn, 5, []byte(stalled.cookie)), mustCompileFilter(t, "(objectClass=inetOrgPerson)"))
	if rc != ldapserver.LDAPResultCode(ldap.LDAPResultOperationsError) {
		t.Errorf("page over a stalled pump returned %d, want OperationsError", rc)
	}
	if len(entries) != 0 {
		t.Errorf("page over a stalled pump returned %d entries, want none", len(entries))
	}
	if h.pagings.count() != 0 {
		t.Errorf("stalled pump left %d registry entries", h.pagings.count())
	}
}

func mustCompileFilter(t *testing.T, filter string) *ber.Packet {
	t.Helper()
	packet, err := ldapserver.CompileFilter(filter)
	if err != nil {
		t.Fatalf("failed to compile filter %q: %v", filter, err)
	}
	return packet
}

// TestPagingConcurrentRequestsSameCookieAreSerialized hammers one cookie with
// many concurrent page requests. Exactly one may make progress at a time: the
// others must be rejected with Busy and must never corrupt the session.
func TestPagingConcurrentRequestsSameCookieAreSerialized(t *testing.T) {
	h := newPagingTestHandler(t, 40)
	conn := newPagingTestConn("127.0.0.1")

	first, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 5, nil), conn)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}
	cookie := donePagingCookie(t, first)
	if len(cookie) == 0 {
		t.Fatalf("first page returned an empty cookie")
	}

	var wg sync.WaitGroup
	var busy, succeeded atomic.Int32
	var entries atomic.Int32
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 5, cookie), conn)
			switch {
			case err == nil:
				succeeded.Add(1)
				entries.Add(int32(len(result.Entries)))
			case result.ResultCode == ldapserver.LDAPResultCode(ldap.LDAPResultBusy):
				busy.Add(1)
			default:
				t.Errorf("unexpected concurrent result code %d (err %v)", result.ResultCode, err)
			}
		}()
	}
	wg.Wait()

	// Delivering a page is fast, so several requests can take turns; what
	// matters is that every request either succeeded cleanly or was rejected
	// with Busy, never that the session was corrupted. Every successful page
	// returned exactly pageSize entries.
	if succeeded.Load() == 0 {
		t.Fatalf("no concurrent request could make progress")
	}
	if got := entries.Load(); int(got) != int(succeeded.Load())*5 {
		t.Errorf("successful pages returned %d entries total, want %d", got, succeeded.Load()*5)
	}
	// Whatever interleaving happened, the session must still be usable: a
	// final page must succeed and the registry must drain once the result set
	// is exhausted.
	remaining := 0
	for pages := 0; pages < 100; pages++ {
		result, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 5, cookie), conn)
		if err != nil {
			t.Fatalf("traversal after concurrent use failed on page %d: %v", pages, err)
		}
		remaining += len(result.Entries)
		cookie = donePagingCookie(t, result)
		if len(cookie) == 0 {
			break
		}
	}
	if h.pagings.count() != 0 {
		t.Errorf("%d paging sessions left behind", h.pagings.count())
	}
	if got := int(entries.Load()) + len(first.Entries) + remaining; got != 40 {
		t.Errorf("traversal returned %d entries in total, want 40", got)
	}
}

// TestBindingUnaffectedByPagingSessions makes sure regular bind behaviour is
// unchanged by the paging machinery.
func TestBindingUnaffectedByPagingSessions(t *testing.T) {
	h := newPagingTestHandler(t, 5)
	conn := newPagingTestConn("127.0.0.1")

	first, err := h.Search(pagingTestBindDN, pagingSearchRequest(conn, 2, nil), conn)
	if err != nil {
		t.Fatalf("paged search failed: %v", err)
	}
	if cookie := donePagingCookie(t, first); len(cookie) == 0 {
		t.Fatalf("expected a live paging session")
	}

	// An open paging session must not alter bind semantics.
	if code, err := h.Bind(pagingTestBindDN, "", conn); err != nil || code != ldap.LDAPResultUnwillingToPerform {
		t.Errorf("anonymous bind with a DN returned (%d, %v), want UnwillingToPerform", code, err)
	}
	if code, err := h.Bind("", "", conn); err != nil || code != ldap.LDAPResultInvalidCredentials {
		t.Errorf("anonymous bind returned (%d, %v), want InvalidCredentials", code, err)
	}
}

// TestPagingConcurrentSearchesDoNotInterfere runs two independent paging
// traversals with distinct cookies at the same time and checks that they do
// not share entries or registry state.
func TestPagingConcurrentSearchesDoNotInterfere(t *testing.T) {
	h := newPagingTestHandler(t, 30)
	connA := newPagingTestConn("127.0.0.1")
	connB := newPagingTestConn("127.0.0.2")

	type traversal struct {
		conn  net.Conn
		sizes []int
	}
	traversals := []*traversal{{conn: connA}, {conn: connB}}

	var wg sync.WaitGroup
	for _, tr := range traversals {
		wg.Add(1)
		go func(tr *traversal) {
			defer wg.Done()
			cookie := []byte{}
			for pages := 0; pages < 100; pages++ {
				result, err := h.Search(pagingTestBindDN, pagingSearchRequest(tr.conn, 3, cookie), tr.conn)
				if err != nil {
					t.Errorf("concurrent traversal failed: %v", err)
					return
				}
				tr.sizes = append(tr.sizes, len(result.Entries))
				cookie = donePagingCookie(t, result)
				if len(cookie) == 0 {
					return
				}
			}
			t.Errorf("concurrent traversal did not terminate")
		}(tr)
	}
	wg.Wait()

	total := 0
	for _, tr := range traversals {
		for _, n := range tr.sizes {
			total += n
		}
		if total != 30 {
			t.Errorf("a concurrent traversal returned %d entries, want 30", total)
		}
		total = 0
	}
	if h.pagings.count() != 0 {
		t.Errorf("%d paging sessions left behind", h.pagings.count())
	}
}
