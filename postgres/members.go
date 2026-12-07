// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// Membership (PGS-500 to PGS-540).
//
// A member that joined is a tenure_members row holding its member record, live while
// expires_at > now() on the database's clock; the row is separate from store sessions, as Join
// knows the member ID but not the holder. One goroutine per Members, the loop, runs while it has
// joined or has an open Watch channel: it renews the row every RetryPeriod of the Members' Timing
// while joined (the heartbeat), and reads the group every poll interval while a channel is open.
// A view that differs from the latest one in anything but Version takes the next Version and
// replaces, in every open channel, a view not yet received.
//
// Join, SetDraining, Leave and the heartbeat write the row one at a time, under ops. mu guards
// the state; it is never held during a statement. Lock order: ops, then mu.

var (
	_ tenure.Membership  = (*Members)(nil)
	_ tenure.NameChecker = (*Members)(nil)
)

// sqlJoin writes the member row of id $2 with record $3, live for $4 ms (PGS-520).
const sqlJoin = `INSERT INTO tenure_members (grp, id, record, lease_ms, renewed_at, expires_at)
VALUES ($1, $2, $3, $4::bigint, now(), now() + $4::bigint * interval '1 millisecond')
ON CONFLICT (grp, id) DO UPDATE
SET record = EXCLUDED.record, lease_ms = EXCLUDED.lease_ms, renewed_at = EXCLUDED.renewed_at, expires_at = EXCLUDED.expires_at`

// sqlHeartbeat renews the member row of id $2 for $3 ms (PGS-510). It affects no row when the row
// is gone; the heartbeat then writes it again with sqlJoin.
const sqlHeartbeat = `UPDATE tenure_members
SET lease_ms = $3::bigint, renewed_at = now(), expires_at = now() + $3::bigint * interval '1 millisecond'
WHERE grp = $1 AND id = $2`

// sqlLeave deletes the member row of id $2 (PGS-540).
const sqlLeave = `DELETE FROM tenure_members WHERE grp = $1 AND id = $2`

// sqlViewMembers lists the live member rows by ID in byte order, the first read of a poll
// (PGS-510); the second is sqlSlots.
const sqlViewMembers = `SELECT id, record FROM tenure_members
WHERE grp = $1 AND expires_at > now() ORDER BY id COLLATE "C"`

// sqlGCMembers deletes the group's member rows that expired more than $2 ms ago and more than
// their own lease ago (PGS-240).
const sqlGCMembers = `DELETE FROM tenure_members
WHERE grp = $1 AND expires_at + GREATEST($2::bigint, lease_ms) * interval '1 millisecond' < now()`

// Members keeps one member of a group in PostgreSQL and follows the group's members. Create one
// with NewMembers; the zero value is not usable. A Members is safe for concurrent use.
//
// A member that joined has a row in tenure_members with its member record, the JSON document the
// Kubernetes adapter uses: Join writes it, a heartbeat every RetryPeriod of WithTiming's Timing
// keeps it live for LeaseDuration by now() of the database, SetDraining rewrites it and Leave
// deletes it. A member needs no store session. Watch delivers views of the group, also to a
// Members that never joins: the members whose rows are live, sorted by ID in byte order, each
// with the lowest slot whose live holder is one of its incarnations, and the group's slots as
// Store.Slots reports them. A Members reads the group every WithPollInterval while a Watch
// channel is open, and before Watch returns.
type Members struct {
	config

	// now is the Members' monotonic clock, which paces GC only. Tests replace it.
	now func() time.Time

	// ops serializes the writes of the member row: Join, SetDraining, Leave and the heartbeat.
	ops sync.Mutex

	// mu guards the fields below it. It is never held during a statement.
	mu sync.Mutex
	// joined is set by Join and cleared by Leave; self is the member that joined.
	joined bool
	self   core.Member
	// closed is set by Leave, for the Members' life; done is closed then.
	closed bool
	done   chan struct{}
	// version is the Version of view, which hasView says exists.
	version uint64
	view    core.View
	hasView bool
	// watches are the open Watch channels.
	watches map[*watch]struct{}
	// loop is the running loop, nil when none runs.
	loop *loop
	// warned holds, by member ID, the record text whose decoding failure was logged last.
	warned map[string]string
	// lastGC is when the Members last deleted expired member rows, zero before the first time.
	lastGC time.Time
}

// watch is one open Watch channel.
type watch struct {
	ch chan core.View
}

// loop is one run of the Members' goroutine.
type loop struct {
	ctx    context.Context
	cancel context.CancelFunc
	// kick asks the loop for a poll now; it buffers one request.
	kick chan struct{}
	// done is closed when the goroutine has returned.
	done chan struct{}
}

// NewMembers returns a Members of group in db, whose search_path must reach the tables of
// Schema. It runs no statement and never fails: when db is nil, group is not a valid name or an
// option is invalid, every method of the Members returns an error that describes the first of
// these problems, in that order, with options in argument order.
func NewMembers(db *sql.DB, group string, opts ...Option) *Members {
	return &Members{
		config:  newConfig(db, group, opts),
		now:     time.Now,
		done:    make(chan struct{}),
		watches: map[*watch]struct{}{},
		warned:  map[string]string{},
	}
}

// CheckNames returns the Members' configuration error, if any. Otherwise it returns an error for
// the first space, in order, that the group's store cannot hold, and then for a member ID the
// Members cannot hold. It runs no statement.
func (m *Members) CheckNames(spaces []string, member string) error {
	return checkNames(m.err, spaces, member)
}

// Join writes the member row of self, live for the LeaseDuration of the Members' Timing, and
// starts the heartbeat that keeps it live. It replaces a row with the same ID. It returns an
// error that wraps core.ErrInvalidMember when self is not valid, an error when self.ID is longer
// than 255 bytes or not valid UTF-8, an error when the Members has joined already, and
// tenure.ErrClosed after Leave. The Members keeps its own copy of self.Meta.
func (m *Members) Join(ctx context.Context, self core.Member) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.err != nil {
		return m.err
	}
	m.ops.Lock()
	defer m.ops.Unlock()
	m.mu.Lock()
	closed, joined := m.closed, m.joined
	m.mu.Unlock()
	switch {
	case closed:
		return tenure.ErrClosed
	case joined:
		return errors.New("postgres: Join: already joined")
	}
	if err := self.Validate(); err != nil {
		return fmt.Errorf("postgres: Join: %w", err)
	}
	if d := memberDetail(self.ID); d != "" {
		return fmt.Errorf("postgres: Join: invalid member ID %q: %s", self.ID, d)
	}
	self.Meta = maps.Clone(self.Meta)
	if err := m.write(ctx, self); err != nil {
		return fmt.Errorf("postgres: Join: %w", err)
	}
	m.mu.Lock()
	m.joined, m.self = true, self
	m.ensureLoopLocked()
	m.kickLocked()
	m.mu.Unlock()
	return nil
}

// SetDraining rewrites the member row of the member that joined with Draining set to draining.
// Setting the value it already has runs no statement. It returns an error when the Members has
// not joined, and tenure.ErrClosed after Leave.
func (m *Members) SetDraining(ctx context.Context, draining bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.err != nil {
		return m.err
	}
	m.ops.Lock()
	defer m.ops.Unlock()
	m.mu.Lock()
	closed, joined, self := m.closed, m.joined, m.self
	m.mu.Unlock()
	switch {
	case closed:
		return tenure.ErrClosed
	case !joined:
		return errors.New("postgres: SetDraining: not joined")
	case self.Draining == draining:
		return nil
	}
	self.Draining = draining
	if err := m.write(ctx, self); err != nil {
		return fmt.Errorf("postgres: SetDraining: %w", err)
	}
	m.mu.Lock()
	m.self = self
	m.kickLocked()
	m.mu.Unlock()
	return nil
}

// write writes the member row of self, live for the Members' LeaseDuration. The caller holds ops.
func (m *Members) write(ctx context.Context, self core.Member) error {
	_, err := m.db.ExecContext(ctx, sqlJoin, m.group, self.ID, encodeMember(self), leaseMillis(m.timing.LeaseDuration))
	return err
}

// Leave deletes the member row of the member that joined, delivers a view without it, closes
// every channel Watch returned and stops the Members' goroutine. From then on Join, SetDraining
// and Watch return tenure.ErrClosed. Leave before Join, or again, runs no statement, closes the
// Members as well and returns nil. When the deletion fails, Leave returns the error and the
// Members stays joined.
func (m *Members) Leave(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.err != nil {
		return m.err
	}
	var stopped *loop
	// Wait for the loop to return after ops is unlocked, as the heartbeat takes ops.
	defer func() {
		if stopped != nil {
			<-stopped.done
		}
	}()
	m.ops.Lock()
	defer m.ops.Unlock()
	m.mu.Lock()
	closed, joined, id := m.closed, m.joined, m.self.ID
	m.mu.Unlock()
	if closed {
		return nil
	}
	if joined {
		if _, err := m.db.ExecContext(ctx, sqlLeave, m.group, id); err != nil {
			return fmt.Errorf("postgres: Leave: %w", err)
		}
	}
	m.mu.Lock()
	m.closed, m.joined = true, false
	stopped, m.loop = m.loop, nil
	hasWatches := len(m.watches) > 0
	m.mu.Unlock()
	if stopped != nil {
		stopped.cancel()
	}

	// The last view, without the member: read now, or else the latest one without it.
	var last core.View
	if hasWatches {
		v, err := m.poll(ctx)
		if err != nil {
			m.logger.Warn("postgres: reading the group after Leave failed", "group", m.group, "err", err)
			m.mu.Lock()
			v = m.view
			m.mu.Unlock()
		}
		last = withoutMember(v, id)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if hasWatches {
		m.publishLocked(last)
	}
	for w := range m.watches {
		delete(m.watches, w)
		close(w.ch)
	}
	close(m.done)
	return nil
}

// withoutMember returns v without the member id, sharing nothing with v's Members.
func withoutMember(v core.View, id string) core.View {
	v.Members = slices.DeleteFunc(slices.Clone(v.Members), func(x core.Member) bool { return x.ID == id })
	return v
}

// Watch reads the group and returns a channel that holds the current view and receives each later
// one, polled every WithPollInterval. It works without Join. The channel holds one view, and a
// newer view replaces one not yet received. It is closed when ctx is done and when Leave returns
// nil. Watch returns tenure.ErrClosed after Leave, and an error when the first read fails.
func (m *Members) Watch(ctx context.Context) (<-chan core.View, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.err != nil {
		return nil, m.err
	}
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return nil, tenure.ErrClosed
	}
	v, err := m.poll(ctx)
	if err != nil {
		return nil, fmt.Errorf("postgres: Watch: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, tenure.ErrClosed
	}
	m.publishLocked(v)
	w := &watch{ch: make(chan core.View, 1)}
	w.ch <- m.view
	m.watches[w] = struct{}{}
	m.ensureLoopLocked()
	go m.unwatchAt(ctx, w)
	return w.ch, nil
}

// unwatchAt closes w's channel once ctx is done, unless Leave closes it first.
func (m *Members) unwatchAt(ctx context.Context, w *watch) {
	select {
	case <-ctx.Done():
	case <-m.done:
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.watches[w]; !ok {
		return
	}
	delete(m.watches, w)
	close(w.ch)
	m.stopIfIdleLocked()
}

// publishLocked makes v the latest view, with the next Version, when it differs from the latest
// one in anything but Version, and puts it in every open channel, replacing a view not yet
// received. The caller holds mu.
func (m *Members) publishLocked(v core.View) {
	if m.hasView && sameView(m.view, v) {
		return
	}
	m.version++
	v.Version = m.version
	m.view, m.hasView = v, true
	for w := range m.watches {
		select {
		case <-w.ch:
		default:
		}
		w.ch <- v
	}
}

// sameView reports whether x and y are the same view but for Version: the same members with the
// same data, Slot included and Meta compared by content, and the same slot data.
func sameView(x, y core.View) bool {
	return x.Slots == y.Slots && slices.Equal(x.SlotHolders, y.SlotHolders) &&
		slices.EqualFunc(x.Members, y.Members, func(a, b core.Member) bool {
			return a.ID == b.ID && a.Addr == b.Addr && a.Draining == b.Draining && a.Slot == b.Slot &&
				maps.Equal(a.Meta, b.Meta) && a.JoinAt.Equal(b.JoinAt) && a.LeaveAt.Equal(b.LeaveAt)
		})
}

// poll reads the view of the group in one REPEATABLE READ read-only transaction (PGS-510): the
// live member rows and the slots with their live holders. A member's Slot is the lowest slot
// whose holder is one of its incarnations. A row whose record does not decode is left out and
// logged at Warn once per record text.
func (m *Members) poll(ctx context.Context) (core.View, error) {
	type row struct{ id, record string }
	var rows []row
	var count int
	held := map[int]string{}
	err := inReadTx(ctx, m.db, func(tx *sql.Tx) error {
		r, err := tx.QueryContext(ctx, sqlViewMembers, m.group)
		if err != nil {
			return err
		}
		defer func() { _ = r.Close() }()
		for r.Next() {
			var x row
			if err := r.Scan(&x.id, &x.record); err != nil {
				return err
			}
			rows = append(rows, x)
		}
		if err := r.Err(); err != nil {
			return err
		}
		s, err := tx.QueryContext(ctx, sqlSlots, m.group)
		if err != nil {
			return err
		}
		defer func() { _ = s.Close() }()
		for s.Next() {
			var slot sql.NullInt64
			var holder sql.NullString
			if err := s.Scan(&count, &slot, &holder); err != nil {
				return err
			}
			if slot.Valid && holder.Valid {
				held[int(slot.Int64)] = holder.String
			}
		}
		return s.Err()
	})
	if err != nil {
		return core.View{}, err
	}

	var v core.View
	if count > 0 {
		v.Slots = count
		v.SlotHolders = make([]string, count)
		for n, h := range held {
			if n < count {
				v.SlotHolders[n] = h
			}
		}
	}
	slotOf := map[string]int{}
	for n := len(v.SlotHolders) - 1; n >= 0; n-- {
		if h := v.SlotHolders[n]; h != "" {
			slotOf[memberOf(h)] = n
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	seen := map[string]bool{}
	for _, r := range rows {
		seen[r.id] = true
		member, err := decodeMember(r.id, r.record)
		if err != nil {
			if m.warned[r.id] != r.record {
				m.warned[r.id] = r.record
				m.logger.Warn("postgres: invalid member record", "group", m.group, "id", r.id, "err", err)
			}
			continue
		}
		delete(m.warned, r.id)
		if n, ok := slotOf[member.ID]; ok {
			member.Slot = n
		}
		v.Members = append(v.Members, member)
	}
	for id := range m.warned {
		if !seen[id] {
			delete(m.warned, id)
		}
	}
	slices.SortFunc(v.Members, func(x, y core.Member) int { return strings.Compare(x.ID, y.ID) })
	return v, nil
}

// inReadTx runs f in a REPEATABLE READ read-only transaction of db, which it then commits.
func inReadTx(ctx context.Context, db *sql.DB, f func(tx *sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	if err := f(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// ensureLoopLocked starts the loop when none runs and the Members has joined or has an open
// channel. The caller holds mu.
func (m *Members) ensureLoopLocked() {
	if m.loop != nil || m.closed || (!m.joined && len(m.watches) == 0) {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	l := &loop{ctx: ctx, cancel: cancel, kick: make(chan struct{}, 1), done: make(chan struct{})}
	m.loop = l
	go m.run(l)
}

// stopIfIdleLocked stops the loop when the Members has neither joined nor an open channel. The
// caller holds mu.
func (m *Members) stopIfIdleLocked() {
	if m.loop != nil && !m.joined && len(m.watches) == 0 {
		m.loop.cancel()
		m.loop = nil
	}
}

// kickLocked asks the loop for a poll now. The caller holds mu.
func (m *Members) kickLocked() {
	if m.loop == nil {
		return
	}
	select {
	case m.loop.kick <- struct{}{}:
	default:
	}
}

// run is the loop: the heartbeat every RetryPeriod and a poll every poll interval and on a
// kick, until l is canceled.
func (m *Members) run(l *loop) {
	defer close(l.done)
	heartbeat := time.NewTicker(m.timing.RetryPeriod)
	defer heartbeat.Stop()
	poll := time.NewTicker(m.pollInterval)
	defer poll.Stop()
	for {
		select {
		case <-l.ctx.Done():
			return
		case <-heartbeat.C:
			m.heartbeat(l.ctx)
		case <-poll.C:
			m.refresh(l.ctx)
		case <-l.kick:
			m.refresh(l.ctx)
		}
	}
}

// heartbeat renews the member row while the Members has joined, writing it again when it is
// gone, and then deletes long-expired member rows at most once per GC interval (PGS-240). A
// failure is logged at Warn.
func (m *Members) heartbeat(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, m.timing.LeaseDuration)
	defer cancel()
	m.ops.Lock()
	defer m.ops.Unlock()
	m.mu.Lock()
	joined, self := m.joined && !m.closed, m.self
	m.mu.Unlock()
	if !joined {
		return
	}
	res, err := m.db.ExecContext(ctx, sqlHeartbeat, m.group, self.ID, leaseMillis(m.timing.LeaseDuration))
	var n int64
	if err == nil {
		n, err = res.RowsAffected()
	}
	if err == nil && n == 0 {
		err = m.write(ctx, self)
	}
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Warn("postgres: member heartbeat failed", "group", m.group, "id", self.ID, "err", err)
		}
		return
	}
	m.collect(ctx)
}

// collect deletes the group's long-expired member rows, at most once per the GC interval of the
// Members' monotonic clock. A failure is logged at Warn.
func (m *Members) collect(ctx context.Context) {
	if m.gc == 0 {
		return
	}
	m.mu.Lock()
	now := m.now()
	if !m.lastGC.IsZero() && now.Sub(m.lastGC) < m.gc {
		m.mu.Unlock()
		return
	}
	m.lastGC = now
	m.mu.Unlock()
	if _, err := m.db.ExecContext(ctx, sqlGCMembers, m.group, m.gc.Milliseconds()); err != nil {
		m.logger.Warn("postgres: deleting expired member rows failed", "group", m.group, "err", err)
	}
}

// refresh polls the group while a channel is open and publishes the view. A failure is logged at
// Warn, and the views stay as they are.
func (m *Members) refresh(ctx context.Context) {
	m.mu.Lock()
	idle := len(m.watches) == 0 || m.closed
	m.mu.Unlock()
	if idle {
		return
	}
	v, err := m.poll(ctx)
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Warn("postgres: reading the group failed", "group", m.group, "err", err)
		}
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		m.publishLocked(v)
	}
}
