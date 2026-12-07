// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package etcd

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// Membership (ETC-500 to ETC-540).
//
// A member that joined is the key P/member/<id>, whose value is its member record (encode.go),
// attached to a lease of the Members' own, separate from store sessions: Join knows the member ID
// but not the holder. While the Members is joined, one goroutine, the keeper, keeps the lease
// alive with the client's keep-alive stream and watches the member key. When the stream ends, as
// it does once etcd no longer has the lease, or the key is deleted, before Leave, the keeper
// grants a new lease and puts the key again at once, and then every RetryPeriod until one
// succeeds, logging each failure at Warn (ETC-510). Watching the key replaces a revoked lease at
// once: the stream would notice only at its next renewal, up to 1.5 s later.
//
// While a Watch channel is open, one goroutine, the view loop, follows the group: Watch reads a
// snapshot of P/member/, P/slots and P/slot/ at a revision R in one transaction, and the loop
// watches the prefixes P/member/ and P/slot (which holds P/slots and P/slot/) from R + 1, applying
// each event to the snapshot (ETC-520). After a watch error, cancellation or compaction, it reads
// a new snapshot every RetryPeriod until one succeeds. A view that differs from the latest one in
// anything but Version takes the next Version and replaces, in every open channel, a view not yet
// received. The loop stops when the last channel closes.
//
// Join, SetDraining, Leave and the keeper's rejoins write the member key one at a time, under
// ops. mu guards the state; it is never held during a request. Lock order: ops, then mu. wg
// counts every goroutine of the Members, and Leave waits for them all.

var (
	_ tenure.Membership  = (*Members)(nil)
	_ tenure.NameChecker = (*Members)(nil)
)

// Members keeps one member of a group in etcd and follows the group's members. Create one with
// NewMembers; the zero value is not usable. A Members is safe for concurrent use.
//
// A member that joined is a key under the group's prefix holding its member record, the JSON
// document the Kubernetes adapter uses, attached to an etcd lease of the Members' own, of
// WithTiming's LeaseDuration rounded up to a whole second; the client's keep-alive stream renews
// the lease. A member needs no store session. Watch delivers views of the group, also to a
// Members that never joins: the members whose keys exist, sorted by ID in byte order, each with
// the lowest slot below the count that one of its incarnations holds, and the group's slots as
// Store.Slots reports them.
type Members struct {
	config

	// ops serializes the writes of the member key: Join, SetDraining, Leave and the keeper's
	// rejoins.
	ops sync.Mutex

	// mu guards the fields below it. It is never held during a request.
	mu sync.Mutex
	// joined is set by Join and cleared by Leave; self is the member that joined, and leaseID the
	// lease of its key.
	joined  bool
	self    core.Member
	leaseID clientv3.LeaseID
	// keeper is the running keeper, nil when none runs.
	keeper *run
	// closed is set by Leave, for the Members' life; done is closed then.
	closed bool
	done   chan struct{}
	// version is the Version of view, which hasView says exists. viewRev is the latest revision
	// of the group's keys a view was made from.
	version uint64
	view    core.View
	hasView bool
	viewRev int64
	// watches are the open Watch channels.
	watches map[*viewWatch]struct{}
	// loop is the running view loop, nil when none runs.
	loop *run
	// warned holds, by key, the mod revision at which a value left out of the views was logged.
	warned map[string]int64

	// wg counts the Members' goroutines: the keeper, the view loop and one per open channel.
	wg sync.WaitGroup
}

// viewWatch is one open Watch channel.
type viewWatch struct {
	ch chan core.View
}

// run is one run of a goroutine of the Members, the keeper or the view loop, which ends once ctx
// is canceled.
type run struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// newRun returns a run whose context the Members owns.
func newRun() *run {
	ctx, cancel := context.WithCancel(context.Background())
	return &run{ctx: ctx, cancel: cancel}
}

// NewMembers returns a Members of the group whose keys begin with prefix followed by "/", the
// prefix of the group's Store. Every request goes through the KV, Lease and Watcher fields of
// client, read at the time of the request. NewMembers sends no request and never fails: when
// client is nil, prefix is not a valid prefix or an option is invalid, every method of the
// Members returns an error that describes the first of these problems, in that order, with
// options in argument order. Prefixes follow NewStore's rules.
func NewMembers(client *clientv3.Client, prefix string, opts ...Option) *Members {
	return &Members{
		config:  newConfig(client, prefix, opts),
		done:    make(chan struct{}),
		watches: map[*viewWatch]struct{}{},
		warned:  map[string]int64{},
	}
}

// CheckNames returns the Members' configuration error, if any. Otherwise it returns an error
// when the Members cannot hold the member ID member. It ignores spaces, which a Members does
// not keep, and sends no request.
func (m *Members) CheckNames(_ []string, member string) error {
	return checkNames(m.err, nil, member)
}

// Join puts the member key of self, attached to a new lease of the LeaseDuration of the Members'
// Timing, and keeps the lease alive with the client's keep-alive stream. It replaces a member
// key with the same ID. When the lease is lost before Leave, the Members puts the key again with
// a new lease, at once and then every RetryPeriod of its Timing until it succeeds. Join returns
// an error that wraps core.ErrInvalidMember when self is not valid, an error when self.ID is
// longer than 255 bytes or not valid UTF-8, an error when the Members has joined already, and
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
		return errors.New("etcd: Join: already joined")
	}
	if err := self.Validate(); err != nil {
		return fmt.Errorf("etcd: Join: %w", err)
	}
	if d := memberDetail(self.ID); d != "" {
		return fmt.Errorf("etcd: Join: invalid member ID %q: %s", self.ID, d)
	}
	self.Meta = maps.Clone(self.Meta)
	lease, rev, err := m.publish(ctx, self)
	if err != nil {
		return fmt.Errorf("etcd: Join: %w", err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.joined, m.self, m.leaseID = true, self, lease
	m.keeper = newRun()
	m.wg.Add(1)
	go m.keep(m.keeper, self.ID, lease, rev)
	return nil
}

// publish grants a lease of the Members' LeaseDuration and puts the member key of self with it,
// and returns the lease and the put's revision. When the put fails, the lease is revoked, best
// effort. The caller holds ops.
func (m *Members) publish(ctx context.Context, self core.Member) (clientv3.LeaseID, int64, error) {
	grant, err := m.lease().Grant(ctx, leaseTTL(m.timing.LeaseDuration))
	if err != nil {
		return clientv3.NoLease, 0, err
	}
	put, err := m.kv().Put(ctx, memberKey(m.prefix, self.ID), encodeMember(self), clientv3.WithLease(grant.ID))
	if err != nil {
		m.revoke(ctx, self.ID, grant.ID)
		return clientv3.NoLease, 0, err
	}
	return grant.ID, put.Header.Revision, nil
}

// revoke revokes lease, a lease of member id, best effort: not found is success, and another
// failure is logged at Warn. It runs also when ctx is done, for at most revokeTimeout.
func (m *Members) revoke(ctx context.Context, id string, lease clientv3.LeaseID) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), revokeTimeout)
	defer cancel()
	if _, err := m.lease().Revoke(ctx, lease); err != nil && !isLeaseNotFound(err) {
		m.logger.Warn("etcd: revoking a member's lease failed",
			"prefix", m.prefix, "id", id, "lease", fmt.Sprintf("%016x", int64(lease)), "err", err)
	}
}

// keep is the keeper of member id, whose key was put at revision rev with lease: it holds the
// lease until it is lost, then puts the key again with a new lease, at once and then every
// RetryPeriod until that succeeds, until r ends. A keep-alive stream that does not start counts
// as a failed try: the next one waits a RetryPeriod, so the keeper never grants lease after
// lease at once.
func (m *Members) keep(r *run, id string, lease clientv3.LeaseID, rev int64) {
	defer m.wg.Done()
	key := memberKey(m.prefix, id)
	for {
		if err := m.hold(r.ctx, key, lease, rev); err != nil && r.ctx.Err() == nil {
			m.logger.Warn("etcd: keeping the member's lease alive failed", "prefix", m.prefix, "id", id, "err", err)
			if sleep(r.ctx, m.timing.RetryPeriod) != nil {
				return
			}
		}
		if r.ctx.Err() != nil {
			return
		}
		for {
			var err error
			if lease, rev, err = m.rejoin(r); err == nil {
				break
			}
			if r.ctx.Err() != nil {
				return
			}
			m.logger.Warn("etcd: putting the member key again failed", "prefix", m.prefix, "id", id, "err", err)
			if sleep(r.ctx, m.timing.RetryPeriod) != nil {
				return
			}
		}
	}
}

// hold keeps lease alive with the client's keep-alive stream, and watches key from rev + 1,
// until the stream ends, the key is deleted or ctx ends. A watch that fails is dropped, and the
// stream alone decides. It returns the error of a keep-alive stream that does not start.
func (m *Members) hold(ctx context.Context, key string, lease clientv3.LeaseID, rev int64) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	alive, err := m.lease().KeepAlive(ctx, lease)
	if err != nil {
		return err
	}
	wch := m.watcher().Watch(ctx, key, clientv3.WithRev(rev+1))
	for {
		select {
		case <-ctx.Done():
			return nil
		case _, ok := <-alive:
			if !ok {
				return nil
			}
		case resp, ok := <-wch:
			if !ok || resp.Err() != nil {
				wch = nil
				continue
			}
			for _, ev := range resp.Events {
				if ev.Type == clientv3.EventTypeDelete {
					return nil
				}
			}
		}
	}
}

// rejoin puts the member key again with a new lease, unless r has ended, and returns the lease
// and the put's revision.
func (m *Members) rejoin(r *run) (clientv3.LeaseID, int64, error) {
	m.ops.Lock()
	defer m.ops.Unlock()
	if err := r.ctx.Err(); err != nil {
		return clientv3.NoLease, 0, err
	}
	m.mu.Lock()
	self := m.self
	m.mu.Unlock()
	ctx, cancel := context.WithTimeout(r.ctx, m.timing.LeaseDuration)
	defer cancel()
	lease, rev, err := m.publish(ctx, self)
	if err != nil {
		return clientv3.NoLease, 0, err
	}
	m.mu.Lock()
	m.leaseID = lease
	m.mu.Unlock()
	return lease, rev, nil
}

// SetDraining puts the member key of the member that joined again, with Draining set to draining
// and the key's current lease. Setting the value it already has sends no request. It returns an
// error when the Members has not joined, and tenure.ErrClosed after Leave.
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
	closed, joined, self, lease := m.closed, m.joined, m.self, m.leaseID
	m.mu.Unlock()
	switch {
	case closed:
		return tenure.ErrClosed
	case !joined:
		return errors.New("etcd: SetDraining: not joined")
	case self.Draining == draining:
		return nil
	}
	self.Draining = draining
	if _, err := m.kv().Put(ctx, memberKey(m.prefix, self.ID), encodeMember(self), clientv3.WithLease(lease)); err != nil {
		return fmt.Errorf("etcd: SetDraining: %w", err)
	}
	m.mu.Lock()
	m.self = self
	m.mu.Unlock()
	return nil
}

// Leave revokes the lease of the member key of the member that joined, which deletes the key,
// stops renewing it, delivers a view without the member, read after the revocation, closes every
// channel Watch returned and waits for the Members' goroutines to stop. From then on Join,
// SetDraining and Watch return tenure.ErrClosed. Leave before Join, or again, sends no request,
// closes the Members as well and returns nil. When the revocation fails, Leave returns the error
// and the Members stays joined.
func (m *Members) Leave(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.err != nil {
		return m.err
	}
	stopped := false
	// Wait for the goroutines after ops and mu are unlocked, as a rejoin takes ops.
	defer func() {
		if stopped {
			m.wg.Wait()
		}
	}()
	m.ops.Lock()
	defer m.ops.Unlock()
	m.mu.Lock()
	closed, joined, id, lease := m.closed, m.joined, m.self.ID, m.leaseID
	m.mu.Unlock()
	if closed {
		stopped = true
		return nil
	}
	if joined {
		if _, err := m.lease().Revoke(ctx, lease); err != nil && !isLeaseNotFound(err) {
			return fmt.Errorf("etcd: Leave: %w", err)
		}
	}
	stopped = true
	m.mu.Lock()
	m.closed, m.joined = true, false
	for _, r := range []*run{m.keeper, m.loop} {
		if r != nil {
			r.cancel()
		}
	}
	m.keeper, m.loop = nil, nil
	hasWatches := len(m.watches) > 0
	m.mu.Unlock()

	// The last view, without the member: read now, or else the latest one without it. Before
	// Join, no view has the member: the channels just close.
	var last core.View
	var lastRev int64
	if joined && hasWatches {
		st, err := m.snapshot(ctx)
		m.mu.Lock()
		if err != nil {
			m.logger.Warn("etcd: reading the group after Leave failed", "prefix", m.prefix, "err", err)
			last = m.view
		} else {
			last, lastRev = m.viewLocked(st), st.rev
		}
		m.mu.Unlock()
		last = withoutMember(last, id)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if joined && hasWatches {
		m.publishLocked(last, lastRev)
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

// Watch returns a channel that holds the current view and receives each later one. It works
// without Join. The first Watch of a Members with no open channel reads the group's members and
// slots in one transaction, and the Members then follows them with etcd watches while a channel
// is open, reading them again after a watch fails. The channel holds one view, and a newer view
// replaces one not yet received. It is closed when ctx is done and when Leave returns nil. Watch
// returns tenure.ErrClosed after Leave, and an error when its read fails.
func (m *Members) Watch(ctx context.Context) (<-chan core.View, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.err != nil {
		return nil, m.err
	}
	var st *viewState
	for {
		m.mu.Lock()
		switch {
		case m.closed:
			m.mu.Unlock()
			return nil, tenure.ErrClosed
		case m.loop == nil && st != nil && st.rev < m.viewRev:
			// A loop that stopped while this Watch read made a view from a later revision: the
			// read is stale, so read again rather than send an older view as a newer one.
			st = nil
		case m.loop == nil && st != nil:
			m.publishLocked(m.viewLocked(st), st.rev)
			m.loop = newRun()
			m.wg.Add(1)
			go m.follow(m.loop, st)
			fallthrough
		case m.loop != nil:
			defer m.mu.Unlock()
			w := &viewWatch{ch: make(chan core.View, 1)}
			w.ch <- m.view
			m.watches[w] = struct{}{}
			m.wg.Add(1)
			go m.unwatchAt(ctx, w)
			return w.ch, nil
		}
		m.mu.Unlock()
		var err error
		if st, err = m.snapshot(ctx); err != nil {
			return nil, fmt.Errorf("etcd: Watch: %w", err)
		}
	}
}

// unwatchAt closes w's channel once ctx is done, unless Leave closes it first, and stops the view
// loop when no channel is left open.
func (m *Members) unwatchAt(ctx context.Context, w *viewWatch) {
	defer m.wg.Done()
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
	if len(m.watches) == 0 && m.loop != nil {
		m.loop.cancel()
		m.loop = nil
	}
}

// publishLocked makes v the latest view, with the next Version, when it differs from the latest
// one in anything but Version, and puts it in every open channel, replacing a view not yet
// received. rev is the revision of the group's keys v was made from, 0 when unknown. The caller
// holds mu.
func (m *Members) publishLocked(v core.View, rev int64) {
	m.viewRev = max(m.viewRev, rev)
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

// viewState is the group's member and slot keys as of revision rev: a snapshot with the events
// after it applied.
type viewState struct {
	rev int64
	// kvs holds every key under P/member/ and P/slot/, and P/slots, by key.
	kvs map[string]*mvccpb.KeyValue
}

// slotWatchPrefix returns P/slot, the prefix of P/slots and of every slot key, which the view
// loop watches.
func slotWatchPrefix(p string) string { return p + "/slot" }

// inView reports whether key is one the views are made of: P/slots, or a key under P/member/ or
// P/slot/.
func (m *Members) inView(key string) bool {
	return key == slotsKey(m.prefix) || strings.HasPrefix(key, memberPrefix(m.prefix)) ||
		strings.HasPrefix(key, slotPrefix(m.prefix))
}

// snapshot reads the group's member and slot keys in one transaction (ETC-520).
func (m *Members) snapshot(ctx context.Context) (*viewState, error) {
	resp, err := m.kv().Txn(ctx).Then(
		clientv3.OpGet(memberPrefix(m.prefix), clientv3.WithPrefix()),
		clientv3.OpGet(slotsKey(m.prefix)),
		clientv3.OpGet(slotPrefix(m.prefix), clientv3.WithPrefix()),
	).Commit()
	if err != nil {
		return nil, err
	}
	st := &viewState{rev: resp.Header.Revision, kvs: map[string]*mvccpb.KeyValue{}}
	for i := range 3 {
		for _, kv := range rangeKVs(resp, i) {
			st.kvs[string(kv.Key)] = kv
		}
	}
	return st, nil
}

// follow is the view loop of run r, from the snapshot st: it follows the group's member and
// slot keys and publishes each new view, and reads a new snapshot every RetryPeriod after a
// watch fails, until r ends.
func (m *Members) follow(r *run, st *viewState) {
	defer m.wg.Done()
	for {
		err := m.followFrom(r, st)
		if r.ctx.Err() != nil {
			return
		}
		m.logger.Warn("etcd: watching the group failed", "prefix", m.prefix, "err", err)
		for {
			if sleep(r.ctx, m.timing.RetryPeriod) != nil {
				return
			}
			if st, err = m.snapshot(r.ctx); err == nil {
				break
			}
			if r.ctx.Err() != nil {
				return
			}
			m.logger.Warn("etcd: reading the group failed", "prefix", m.prefix, "err", err)
		}
		m.mu.Lock()
		if m.loop == r {
			m.publishLocked(m.viewLocked(st), st.rev)
		}
		m.mu.Unlock()
	}
}

// errWatchEnded is followFrom's error when a watch channel closes with no error.
var errWatchEnded = errors.New("etcd: the watch ended")

// followFrom watches the prefixes P/member/ and P/slot from st's revision + 1, applies their
// events to st and publishes each new view while r is the view loop, until a watch fails, ends,
// is canceled or compacted, or r ends.
func (m *Members) followFrom(r *run, st *viewState) error {
	ctx, cancel := context.WithCancel(clientv3.WithRequireLeader(r.ctx))
	defer cancel()
	members := m.watcher().Watch(ctx, memberPrefix(m.prefix), clientv3.WithPrefix(), clientv3.WithRev(st.rev+1))
	slots := m.watcher().Watch(ctx, slotWatchPrefix(m.prefix), clientv3.WithPrefix(), clientv3.WithRev(st.rev+1))
	for {
		var resp clientv3.WatchResponse
		var ok bool
		select {
		case <-ctx.Done():
			return ctx.Err()
		case resp, ok = <-members:
		case resp, ok = <-slots:
		}
		if !ok {
			return errWatchEnded
		}
		if err := resp.Err(); err != nil {
			return err
		}
		if len(resp.Events) == 0 {
			continue
		}
		for _, ev := range resp.Events {
			key := string(ev.Kv.Key)
			if !m.inView(key) {
				continue
			}
			if ev.Type == clientv3.EventTypeDelete {
				delete(st.kvs, key)
			} else {
				st.kvs[key] = ev.Kv
			}
			st.rev = max(st.rev, ev.Kv.ModRevision)
		}
		m.mu.Lock()
		if m.loop == r {
			m.publishLocked(m.viewLocked(st), st.rev)
		}
		m.mu.Unlock()
	}
}

// viewLocked returns the view of st, with no Version: the members whose keys hold a valid member
// record, sorted by ID in byte order, each with the lowest slot below the count that one of its
// incarnations holds, else -1, and the slot count and holders as Store.Slots returns them. A
// member value that does not decode or names another ID, a malformed count and a malformed slot
// value are left out (a malformed count reads as 0), and logged at Warn once per key and mod
// revision. The caller holds mu.
func (m *Members) viewLocked(st *viewState) core.View {
	var v core.View
	sk := slotsKey(m.prefix)
	if kv := st.kvs[sk]; kv != nil {
		n, err := parseCountValue(sk, string(kv.Value))
		if err != nil {
			m.warnLocked(kv, "etcd: the views leave out a malformed slot count", err)
		}
		if n > 0 {
			v.Slots, v.SlotHolders = n, make([]string, n)
		}
	}
	type memberKV struct {
		id string
		kv *mvccpb.KeyValue
	}
	var members []memberKV
	for key, kv := range st.kvs {
		if n, ok := parseSlotKey(m.prefix, key); ok {
			h, err := parseSlotValue(key, string(kv.Value))
			if err != nil {
				m.warnLocked(kv, "etcd: the views leave out a malformed slot key", err)
				continue
			}
			if n < v.Slots {
				v.SlotHolders[n] = h
			}
			continue
		}
		if !strings.HasPrefix(key, memberPrefix(m.prefix)) {
			continue
		}
		id, ok := parseMemberKey(m.prefix, key)
		if !ok {
			m.warnLocked(kv, "etcd: the views leave out a key outside the key layout", nil)
			continue
		}
		members = append(members, memberKV{id: id, kv: kv})
	}
	slotOf := map[string]int{}
	for n := len(v.SlotHolders) - 1; n >= 0; n-- {
		if h := v.SlotHolders[n]; h != "" {
			slotOf[memberOf(h)] = n
		}
	}
	slices.SortFunc(members, func(a, b memberKV) int { return strings.Compare(a.id, b.id) })
	for _, x := range members {
		member, err := decodeMember(x.id, string(x.kv.Value))
		if err != nil {
			m.warnLocked(x.kv, "etcd: the views leave out an invalid member record", err)
			continue
		}
		if n, ok := slotOf[member.ID]; ok {
			member.Slot = n
		}
		v.Members = append(v.Members, member)
	}
	for key := range m.warned {
		if st.kvs[key] == nil {
			delete(m.warned, key)
		}
	}
	return v
}

// warnLocked logs msg at Warn for kv, left out of the views, unless it was logged at kv's mod
// revision already. The caller holds mu.
func (m *Members) warnLocked(kv *mvccpb.KeyValue, msg string, err error) {
	key := string(kv.Key)
	if rev, ok := m.warned[key]; ok && rev == kv.ModRevision {
		return
	}
	m.warned[key] = kv.ModRevision
	args := []any{"key", key, "revision", kv.ModRevision}
	if err != nil {
		args = append(args, "err", err)
	}
	m.logger.Warn(msg, args...)
}
