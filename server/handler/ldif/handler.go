/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	ber "github.com/go-asn1-ber/asn1-ber"
	"github.com/go-ldap/ldap/v3"
	"github.com/go-ldap/ldif"
	"github.com/sirupsen/logrus"

	"github.com/libregraph/idm/pkg/ldapdn"
	"github.com/libregraph/idm/pkg/ldapserver"
	"github.com/libregraph/idm/server/handler"
)

type ldifHandler struct {
	logger  logrus.FieldLogger
	fn      string
	options *Options

	baseDN                  string
	adminDN                 string
	allowLocalAnonymousBind bool

	ctx context.Context

	current atomic.Value

	pagings *pagingRegistry
}

var _ handler.Handler = (*ldifHandler)(nil) // Verify that *ldifHandler implements handler.Handler.

func NewLDIFHandler(logger logrus.FieldLogger, fn string, options *Options) (handler.Handler, error) {
	if fn == "" {
		return nil, fmt.Errorf("file name is empty")
	}
	if options.BaseDN == "" {
		return nil, fmt.Errorf("base dn is empty")
	}

	fn, err := filepath.Abs(fn)
	if err != nil {
		return nil, err
	}
	logger = logger.WithField("fn", fn)

	h := &ldifHandler{
		logger:  logger,
		fn:      fn,
		options: options,

		allowLocalAnonymousBind: options.AllowLocalAnonymousBind,

		ctx: context.Background(),

		pagings: newPagingRegistry(defaultSearchPagingIdleTimeout),
	}
	if h.baseDN, err = ldapdn.ParseNormalize(options.BaseDN); err != nil {
		return nil, err
	}
	if h.adminDN, err = ldapdn.ParseNormalize(options.AdminDN); err != nil {
		return nil, err
	}

	err = h.open()
	if err != nil {
		return nil, err
	}

	return h, nil
}

func (h *ldifHandler) open() error {
	if !strings.EqualFold(h.options.BaseDN, h.baseDN) {
		return fmt.Errorf("mismatched BaseDN")
	}

	info, err := os.Stat(h.fn)
	if err != nil {
		return fmt.Errorf("failed to open LDIF: %w", err)
	}

	var l *ldif.LDIF
	index := newIndexMapRegister()

	if info.IsDir() {
		h.logger.Debugln("loading LDIF files from folder")
		h.options.templateBasePath = h.fn
		var parseErrors []error
		l, parseErrors, err = parseLDIFDirectory(h.fn, h.options)
		if err != nil {
			return err
		}
		if len(parseErrors) > 0 {
			for _, parseErr := range parseErrors {
				h.logger.WithError(parseErr).Errorln("LDIF error")
			}
			return fmt.Errorf("error in LDIF files")
		}
	} else {
		h.logger.Debugln("loading LDIF")
		h.options.templateBasePath = filepath.Dir(h.fn)
		l, err = parseLDIFFile(h.fn, h.options)
		if err != nil {
			return err
		}
	}

	t, err := treeFromLDIF(l, index, h.options)
	if err != nil {
		return err
	}

	// Store parsed data as memory value.
	value := &ldifMemoryValue{
		l: l,
		t: t,

		index: index,
	}
	h.current.Store(value)

	h.logger.WithFields(logrus.Fields{
		"version":       l.Version,
		"entries_count": len(l.Entries),
		"tree_length":   t.Len(),
		"base_dn":       h.options.BaseDN,
		"indexes":       len(index),
	}).Debugln("loaded LDIF")

	return nil
}

func (h *ldifHandler) load() *ldifMemoryValue {
	value := h.current.Load()
	return value.(*ldifMemoryValue)
}

func (h *ldifHandler) WithContext(ctx context.Context) handler.Handler {
	if ctx == nil {
		panic("nil context")
	}

	h2 := new(ldifHandler)
	*h2 = *h
	h2.ctx = ctx
	return h2
}

func (h *ldifHandler) Reload(ctx context.Context) error {
	return h.open()
}

func (h *ldifHandler) Add(_ string, _ *ldap.AddRequest, _ net.Conn) (ldapserver.LDAPResultCode, error) {
	return ldap.LDAPResultUnwillingToPerform, errors.New("unsupported operation")
}

func (h *ldifHandler) Bind(bindDN, bindSimplePw string, conn net.Conn) (ldapserver.LDAPResultCode, error) {
	bindDN = strings.ToLower(bindDN)

	logger := h.logger.WithFields(logrus.Fields{
		"bind_dn":     bindDN,
		"remote_addr": conn.RemoteAddr().String(),
	})

	if err := h.validateBindDN(bindDN, conn); err != nil {
		logger.WithError(err).Debugln("ldap bind request BindDN validation failed")
		return ldap.LDAPResultInsufficientAccessRights, nil
	}

	if bindSimplePw == "" {
		logger.Debugf("ldap anonymous bind request")
		if bindDN == "" {
			return ldap.LDAPResultSuccess, nil
		} else {
			return ldap.LDAPResultUnwillingToPerform, nil
		}
	} else {
		logger.Debugf("ldap bind request")
	}

	current := h.load()

	entryRecord, found := current.t.Get([]byte(bindDN))
	if !found {
		err := fmt.Errorf("user not found")
		logger.WithError(err).Debugf("ldap bind error")
		return ldap.LDAPResultInvalidCredentials, nil
	}
	entry := entryRecord.(*ldifEntry)

	if err := entry.validatePassword(bindSimplePw); err != nil {
		logger.WithError(err).Debugf("ldap bind credentials error")
		return ldap.LDAPResultInvalidCredentials, nil
	}
	return ldap.LDAPResultSuccess, nil
}

func (h *ldifHandler) Delete(_ string, _ *ldap.DelRequest, _ net.Conn) (ldapserver.LDAPResultCode, error) {
	return ldap.LDAPResultUnwillingToPerform, errors.New("unsupported operation")
}

func (h *ldifHandler) Modify(_ string, _ *ldap.ModifyRequest, _ net.Conn) (ldapserver.LDAPResultCode, error) {
	return ldap.LDAPResultUnwillingToPerform, errors.New("unsupported operation")
}

func (h *ldifHandler) ModifyDN(_ string, _ *ldap.ModifyDNRequest, _ net.Conn) (ldapserver.LDAPResultCode, error) {
	return ldap.LDAPResultUnwillingToPerform, errors.New("unsupported operation")
}

func (h *ldifHandler) ModifyPasswordExop(_ string, _ *ldap.PasswordModifyRequest, _ net.Conn) (ldapserver.LDAPResultCode, error) {
	return ldap.LDAPResultUnwillingToPerform, errors.New("unsupported operation")
}

func (h *ldifHandler) Search(bindDN string, searchReq *ldap.SearchRequest, conn net.Conn) (ldapserver.ServerSearchResult, error) {
	bindDN = strings.ToLower(bindDN)
	searchBaseDN := strings.ToLower(searchReq.BaseDN)
	logger := h.logger.WithFields(logrus.Fields{
		"bind_dn":        bindDN,
		"search_base_dn": searchBaseDN,
		"remote_addr":    conn.RemoteAddr().String(),
		"controls":       searchReq.Controls,
		"size_limit":     searchReq.SizeLimit,
	})

	logger.Debugf("ldap search request for %s", searchReq.Filter)

	if err := h.validateBindDN(bindDN, conn); err != nil {
		logger.WithError(err).Debugln("ldap search request BindDN validation failed")
		return ldapserver.ServerSearchResult{
			ResultCode: ldap.LDAPResultInsufficientAccessRights,
		}, err
	}

	indexFilter, _ := parseFilterToIndexFilter(searchReq.Filter)

	if !strings.HasSuffix(searchBaseDN, h.baseDN) {
		err := fmt.Errorf("ldap search BaseDN is not in our BaseDN %s", h.baseDN)
		return ldapserver.ServerSearchResult{
			ResultCode: ldap.LDAPResultInsufficientAccessRights,
		}, err
	}

	doneControls := []ldap.Control{}
	var pagingControl *ldap.ControlPaging
	if paging := ldap.FindControl(searchReq.Controls, ldap.ControlTypePaging); paging != nil {
		pagingControl = paging.(*ldap.ControlPaging)
		if searchReq.SizeLimit > 0 && pagingControl.PagingSize >= uint32(searchReq.SizeLimit) {
			pagingControl = nil
		}
	}

	// Paging size zero with a cookie is the RFC 2696 abandon request. It ends
	// the session and returns an empty result with an empty cookie.
	if pagingControl != nil && pagingControl.PagingSize == 0 {
		code := h.abandonSearchPagingSession(string(pagingControl.Cookie))
		if code != ldap.LDAPResultSuccess {
			err := fmt.Errorf("search unable to perform: %d", code)
			return ldapserver.ServerSearchResult{
				ResultCode: code,
			}, err
		}
		return ldapserver.ServerSearchResult{
			Entries:   []*ldap.Entry{},
			Referrals: []string{},
			Controls: []ldap.Control{&ldap.ControlPaging{
				PagingSize: 0,
				Cookie:     []byte{},
			}},
			ResultCode: ldap.LDAPResultSuccess,
		}, nil
	}

	filterPacket, err := ldapserver.CompileFilter(searchReq.Filter)
	if err != nil {
		return ldapserver.ServerSearchResult{
			ResultCode: ldap.LDAPResultOperationsError,
		}, err
	}

	var session *searchPagingSession
	var pageSize uint32
	if pagingControl != nil {
		pageSize = pagingControl.PagingSize
		cookie := string(pagingControl.Cookie)
		if cookie == "" {
			// First page of a new session; the caller owns the new session.
			session, err = h.startSearchPagingSession(conn, searchReq, indexFilter)
			if err != nil {
				return ldapserver.ServerSearchResult{
					ResultCode: ldap.LDAPResultOperationsError,
				}, err
			}
		} else {
			var code ldapserver.LDAPResultCode
			session, code = h.resumeSearchPagingSession(cookie)
			if code != ldap.LDAPResultSuccess {
				logger.WithField("paging_cookie", cookie).Debugf("ldap search paging session rejected: %d", code)
				err := fmt.Errorf("search unable to perform: %d", code)
				return ldapserver.ServerSearchResult{
					ResultCode: code,
				}, err
			}
		}
	}

	var entries []*ldap.Entry
	var pagingCookie []byte
	var resultCode ldapserver.LDAPResultCode
	if session != nil {
		// If the request unwinds unexpectedly, make sure the session is
		// never left owned by a request that no longer exists.
		defer func() {
			if session != nil {
				h.releaseSearchPagingSession(session)
			}
		}()
		entries, pagingCookie, resultCode = h.collectSearchPage(session, pageSize, searchReq, filterPacket)
		session = nil
	} else {
		entries, resultCode = h.collectSearchEntries(h.load(), searchReq, indexFilter, filterPacket)
	}
	if resultCode != ldap.LDAPResultSuccess {
		return ldapserver.ServerSearchResult{
			ResultCode: resultCode,
		}, fmt.Errorf("search failed with result code %d", resultCode)
	}

	if pagingControl != nil {
		doneControls = append(doneControls, &ldap.ControlPaging{
			PagingSize: 0,
			Cookie:     pagingCookie,
		})
	}

	return ldapserver.ServerSearchResult{
		Entries:    entries,
		Referrals:  []string{},
		Controls:   doneControls,
		ResultCode: ldap.LDAPResultSuccess,
	}, nil
}

// walkSearchEntries calls emit for every candidate entry of the search. It
// returns false when emit asked to stop. The candidate set is the index
// lookup result when the filter can be satisfied from an index, otherwise a
// full tree walk scoped to the search BaseDN.
func (h *ldifHandler) walkSearchEntries(current *ldifMemoryValue, searchReq *ldap.SearchRequest, indexFilter [][]string, emit func(*ldifEntry) bool) bool {
	searchBaseDN := strings.ToLower(searchReq.BaseDN)

	load := true
	if len(indexFilter) > 0 {
		// Get entries with help of index.
		load = false
		var results []*[]*ldifEntry
		for _, f := range indexFilter {
			indexed, found := current.index.Load(f[0], f[1], f[2:]...)
			if !found {
				load = true
				break
			}
			results = append(results, &indexed)
		}
		if !load {
			cache := make(map[*ldifEntry]struct{})
			for _, indexed := range results {
				for _, entryRecord := range *indexed {
					if _, cached := cache[entryRecord]; cached {
						// Prevent duplicates.
						continue
					}
					cache[entryRecord] = struct{}{}
					if strings.HasSuffix(entryRecord.DN, searchBaseDN) {
						if ok := emit(entryRecord); !ok {
							return false
						}
					}
				}
			}
		}
	}
	if load {
		// Walk through all entries (this is slow).
		h.logger.WithField("filter", searchReq.Filter).Warnln("ldap search filter does not match any index, using slow walk")
		current.t.WalkSuffix([]byte(searchBaseDN), func(key []byte, entryRecord interface{}) bool {
			return !emit(entryRecord.(*ldifEntry))
		})
	}
	return true
}

// filterSearchEntry applies the request filter, scope and attribute selection
// and reports whether the entry belongs in the result. The returned entry is a
// copy so attribute stripping does not mutate the stored record.
func filterSearchEntry(searchReq *ldap.SearchRequest, entryRecord *ldifEntry, filterPacket *ber.Packet) (*ldap.Entry, bool, ldapserver.LDAPResultCode, error) {
	entry := entryRecord.Entry

	keep, resultCode := ldapserver.ServerApplyFilter(filterPacket, entry)
	if resultCode != ldap.LDAPResultSuccess {
		return nil, false, resultCode, errors.New("search filter apply error")
	}
	if !keep {
		return nil, false, ldap.LDAPResultSuccess, nil
	}

	keep, resultCode = ldapserver.ServerFilterScope(searchReq.BaseDN, searchReq.Scope, entry)
	if resultCode != ldap.LDAPResultSuccess {
		return nil, false, resultCode, errors.New("search scope apply error")
	}
	if !keep {
		return nil, false, ldap.LDAPResultSuccess, nil
	}

	// Make a copy, before filtering attributes.
	e := &ldap.Entry{
		DN:         entry.DN,
		Attributes: make([]*ldap.EntryAttribute, len(entry.Attributes)),
	}
	copy(e.Attributes, entry.Attributes)

	resultCode, err := ldapserver.ServerFilterAttributes(searchReq.Attributes, e)
	if err != nil {
		return nil, false, resultCode, err
	}
	return e, true, ldap.LDAPResultSuccess, nil
}

// collectSearchEntries gathers all matching entries for a non paged search.
func (h *ldifHandler) collectSearchEntries(current *ldifMemoryValue, searchReq *ldap.SearchRequest, indexFilter [][]string, filterPacket *ber.Packet) ([]*ldap.Entry, ldapserver.LDAPResultCode) {
	entries := []*ldap.Entry{}
	var count uint32
	var failure ldapserver.LDAPResultCode = ldap.LDAPResultSuccess
	h.walkSearchEntries(current, searchReq, indexFilter, func(entryRecord *ldifEntry) bool {
		entry, keep, resultCode, err := filterSearchEntry(searchReq, entryRecord, filterPacket)
		if err != nil || resultCode != ldap.LDAPResultSuccess {
			failure = resultCode
			if failure == ldap.LDAPResultSuccess {
				failure = ldap.LDAPResultOperationsError
			}
			return false
		}
		if !keep {
			return true
		}
		entries = append(entries, entry)
		count++
		// SizeLimit only truncates a non paged search; it does not report
		// SizeLimitExceeded here (the ldif backend runs without EnforceLDAP).
		return searchReq.SizeLimit <= 0 || count < uint32(searchReq.SizeLimit)
	})
	return entries, failure
}

// collectSearchPage reads at most pageSize matching entries from the session's
// delivery pump. When a page is full it peeks one entry ahead so the returned
// cookie is empty exactly when no results remain. The session is released for
// the next request when it still has entries, and ended when it is exhausted.
func (h *ldifHandler) collectSearchPage(session *searchPagingSession, pageSize uint32, searchReq *ldap.SearchRequest, filterPacket *ber.Packet) ([]*ldap.Entry, []byte, ldapserver.LDAPResultCode) {
	entries := []*ldap.Entry{}

	// SizeLimit is a total over all pages of a paging session, so it is
	// accounted for against what has already been delivered.
	if searchReq.SizeLimit > 0 {
		remaining := uint32(searchReq.SizeLimit)
		if session.delivered >= remaining {
			// The size limit was already reached by earlier pages.
			h.endSearchPagingSession(session)
			return entries, []byte{}, ldap.LDAPResultSuccess
		}
		if r := remaining - session.delivered; r < pageSize {
			pageSize = r
		}
	}

	// next returns the next candidate entry from the pump, first draining an
	// entry that a previous page peeked ahead.
	//
	//   - (entry, true):  an entry is available
	//   - (nil, false):   the pump ended, the result set is exhausted
	//   - (nil, false) plus timedOut: the pump made no progress in time
	next := func() (*ldifEntry, bool, bool) {
		if session.pending != nil {
			entry := &ldifEntry{Entry: session.pending}
			session.pending = nil
			return entry, true, false
		}
		timer := time.NewTimer(h.pagings.deliveryWait())
		defer timer.Stop()
		select {
		case entryRecord, ok := <-session.ch:
			if !ok || entryRecord == nil {
				return nil, false, false
			}
			return entryRecord, true, false
		case <-timer.C:
			h.logger.WithField("paging_cookie", session.cookie).Warnln("ldap search paging delivery timeout")
			return nil, false, true
		}
	}

	var count uint32
	for count < pageSize {
		entryRecord, ok, timedOut := next()
		if timedOut {
			// No progress: tear the session down so a stale registry entry
			// and a stuck pump cannot survive, and fail the request rather
			// than return a silently truncated page.
			h.endSearchPagingSession(session)
			return []*ldap.Entry{}, []byte{}, ldap.LDAPResultOperationsError
		}
		if !ok {
			break
		}
		entry, keep, resultCode, err := filterSearchEntry(searchReq, entryRecord, filterPacket)
		if err != nil || resultCode != ldap.LDAPResultSuccess {
			// Abort the whole session on a backend error; nothing may be
			// left behind.
			h.endSearchPagingSession(session)
			if resultCode == ldap.LDAPResultSuccess {
				resultCode = ldap.LDAPResultOperationsError
			}
			return []*ldap.Entry{}, []byte{}, resultCode
		}
		if !keep {
			continue
		}
		entries = append(entries, entry)
		count++
	}

	more := false
	if count == pageSize && count > 0 {
		// Page is full; peek ahead without losing the entry to decide
		// whether a further page is needed. When the full page was the
		// client's size limit, there is nothing more to return anyway.
		if searchReq.SizeLimit <= 0 || session.delivered+count < uint32(searchReq.SizeLimit) {
			entryRecord, ok, timedOut := next()
			if timedOut {
				h.endSearchPagingSession(session)
				return []*ldap.Entry{}, []byte{}, ldap.LDAPResultOperationsError
			}
			if ok {
				session.pending = entryRecord.Entry
				more = true
			}
		}
	}

	session.delivered += count

	var cookie []byte
	if more {
		cookie = []byte(session.cookie)
		h.releaseSearchPagingSession(session)
	} else {
		cookie = []byte{}
		h.endSearchPagingSession(session)
	}
	return entries, cookie, ldap.LDAPResultSuccess
}

func (h *ldifHandler) validateBindDN(bindDN string, conn net.Conn) error {
	if bindDN == "" {
		if h.allowLocalAnonymousBind {
			host, _, _ := net.SplitHostPort(conn.RemoteAddr().String())
			if net.ParseIP(host).IsLoopback() {
				return nil
			}
			return fmt.Errorf("anonymous BindDN rejected")
		}
		return fmt.Errorf("anonymous BindDN not allowed")
	}

	if strings.HasSuffix(bindDN, h.baseDN) {
		return nil
	}
	return fmt.Errorf("the BindDN is not in our BaseDN: %s", h.baseDN)
}

func (h *ldifHandler) Close(bindDN string, conn net.Conn) error {
	h.logger.WithFields(logrus.Fields{
		"bind_dn":     bindDN,
		"remote_addr": conn.RemoteAddr().String(),
	}).Debugln("ldap close")

	// The connection is gone, so every paging session scoped to it can never
	// be resumed. Tear them down so neither registry entries nor pumps linger.
	h.endSearchPagingSessionsForConn(conn)

	return nil
}
