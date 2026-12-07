// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/memberlist"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
)

// Lifecycle (GSP-200 to GSP-330, GSP-600, GSP-610).
//
// Each Join starts one memberlist instance, a run, named after the member's ID. The run is the
// instance's Delegate, EventDelegate, AliveDelegate and ConflictDelegate. memberlist calls the
// event, alive and conflict callbacks under its node lock, so they never call memberlist: they decode the node's metadata, update nodes, the map from
// node name to member, under mu, and publish the view by draining and refilling each channel,
// which never blocks. NodeMeta encodes the run's own record under mu. Lock order: memberlist's
// node lock, then mu; so no method holds mu while it calls memberlist.
//
// A run's events count only while it is cur, the Membership's current run; a stopped run's late
// callbacks (a suspicion timer that fires after Shutdown) change nothing. While Join is still
// joining, events update nodes but publish nothing: the first view with the member comes when
// Join succeeds.

// leaveTimeout is how long Leave waits for its leave message to go out when ctx has no deadline.
const leaveTimeout = 5 * time.Second

// Membership is one member of a gossip cluster. Create one with Members; the zero value is not
// usable. A Membership is safe for concurrent use.
//
// Join starts gossip and joins the cluster; Watch delivers views of the cluster; Leave announces
// the leave and stops gossip for good. A view lists the members memberlist knows to be alive or
// suspects of failure, sorted by ID; it never lists slots. A Membership that has not joined sees
// no one: its view is the empty view with Version 1.
type Membership struct {
	// cfg is the Config passed to Members, with defaults applied and its own Seeds and
	// SecretKeys.
	cfg Config
	// conf is the effective memberlist configuration Members built. It is never modified: each
	// Join works on a copy.
	conf *memberlist.Config
	// log is cfg.Logger with the attribute component=gossip.
	log *slog.Logger

	// mu guards the fields below. It is never held while calling memberlist.
	mu sync.Mutex
	// closed is set by Leave, for the Membership's life.
	closed bool
	// cur is the current run: from the start of Join until a failed Join returns or Leave stops
	// it; nil otherwise.
	cur *run
	// nodes holds the decoded members of cur's events, by node name.
	nodes map[string]core.Member
	// version and members are the Version and the members of the latest view.
	version uint64
	members []core.Member
	// watches are the open Watch channels.
	watches map[*watch]struct{}
}

// run is one memberlist instance, started by Join.
type run struct {
	m *Membership
	// cancel ends the context Join joins with; Leave calls it to stop a Join still joining.
	cancel context.CancelFunc
	// done is closed when Join has returned.
	done chan struct{}
	// halted is done once Leave has begun to stop the joined run; halt ends it. It ends the
	// rejoin loop and the waits of SetDraining and LeaveAt.
	halted context.Context
	halt   context.CancelFunc
	// seeds are the Seeds that are not the member's own address, set by start before Join
	// succeeds.
	seeds []string
	// rejoins counts the rejoin loop, which Leave waits for.
	rejoins sync.WaitGroup
	// sending is held while memberlist's UpdateNode runs: calls must not overlap (see send).
	sending sync.Mutex

	// The fields below are guarded by m.mu.

	// self is the local record that NodeMeta encodes.
	self core.Member
	// list is the memberlist instance, once created; addr is the address it is bound to.
	list *memberlist.Memberlist
	addr string
	// joined is set when Join succeeds; from then on events publish views.
	joined bool
	// changes counts the changes of self by SetDraining and LeaveAt; encoded is the count when
	// NodeMeta last encoded self, and sent the count memberlist last finished broadcasting.
	changes, encoded, sent uint64
}

// watch is one channel returned by Watch.
type watch struct {
	ch   chan core.View
	stop func() bool // stops the context.AfterFunc that closes ch
}

// newMembership returns a Membership of cfg, which Members checked, and its effective memberlist
// configuration.
func newMembership(cfg Config, conf *memberlist.Config) *Membership {
	return &Membership{
		cfg:     cfg,
		conf:    conf,
		log:     cfg.Logger.With(slog.String("component", "gossip")),
		version: 1,
		watches: make(map[*watch]struct{}),
	}
}

// Join starts gossip under the member's ID and joins the cluster through Seeds, or founds a new
// cluster when Seeds lists no address but its own. It returns once the member is in the view.
//
// Join checks, in order: ctx; that the Membership has not left (tenure.ErrClosed); that self is
// valid, with an error that wraps core.ErrInvalidMember; that it has not joined already; that self
// with JoinAt and LeaveAt truncated to milliseconds, as gossip carries them, is still valid; and
// that its encoding leaves room for a LeaveAt set later within MaxMemberData (ErrMemberTooLarge).
// The Membership keeps its own copy of self.Meta.
//
// Join tries every seed but its own address, and tries again every RetryInterval until one
// answers or ctx ends; then it returns an error that wraps ctx.Err(), stops gossip and may be
// called again. When Seeds also lists the member's own address, one attempt that reaches no
// other seed founds a cluster instead. A seed that is this member's own bound or advertised
// address, as an IP address and port, is never contacted.
func (m *Membership) Join(ctx context.Context, self core.Member) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rec := record(self)
	m.mu.Lock()
	if err := m.checkJoin(self, rec); err != nil {
		m.mu.Unlock()
		return err
	}
	jctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r := &run{m: m, cancel: cancel, done: make(chan struct{}), self: rec}
	r.halted, r.halt = context.WithCancel(context.Background())
	m.cur = r
	m.nodes = make(map[string]core.Member)
	m.mu.Unlock()
	defer close(r.done)

	err := m.start(jctx, r)

	m.mu.Lock()
	ok := err == nil && !m.closed
	if ok {
		r.joined = true
		m.publish()
		if every := m.cfg.RejoinInterval; every > 0 && len(r.seeds) > 0 {
			r.rejoins.Add(1)
			go r.rejoin(r.list, every)
		}
	} else {
		m.cur, m.nodes = nil, nil
	}
	closed, list := m.closed, r.list
	m.mu.Unlock()
	if ok {
		return nil
	}
	r.halt()
	if list != nil {
		if err == nil {
			// Leave came after the member joined other members: tell them it left.
			m.leaveList(list, time.Second)
		}
		_ = list.Shutdown()
	}
	if closed {
		return tenure.ErrClosed
	}
	return err
}

// checkJoin runs Join's checks after ctx. rec is self as gossip carries it. The caller holds mu.
func (m *Membership) checkJoin(self, rec core.Member) error {
	if m.closed {
		return tenure.ErrClosed
	}
	if err := self.Validate(); err != nil {
		return fmt.Errorf("gossip: %w", err)
	}
	if m.cur != nil {
		return errors.New("gossip: already joined")
	}
	if err := rec.Validate(); err != nil {
		return fmt.Errorf("gossip: %w", err)
	}
	return checkSize(rec)
}

// record returns self as gossip carries it, equal to what decoding its encoding returns: its own
// copy of Meta (nil when empty), JoinAt and LeaveAt truncated to milliseconds in UTC, and Slot -1.
func record(self core.Member) core.Member {
	self.Meta = maps.Clone(self.Meta)
	if len(self.Meta) == 0 {
		self.Meta = nil
	}
	self.JoinAt = wireTime(self.JoinAt)
	self.LeaveAt = wireTime(self.LeaveAt)
	self.Slot = -1
	return self
}

// wireTime returns t as gossip carries it: truncated to milliseconds, in UTC, and the zero time
// unchanged.
func wireTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.Truncate(time.Millisecond).UTC()
}

// start creates r's memberlist instance and joins through the seeds (GSP-200 to GSP-230).
func (m *Membership) start(ctx context.Context, r *run) error {
	c := *m.conf
	c.Name = r.self.ID
	c.Delegate = r
	c.Events = r
	c.Alive = r
	c.Conflict = r
	list, err := memberlist.Create(&c)
	if err != nil {
		return fmt.Errorf("gossip: join: %w", err)
	}
	// Create has set the port it bound, when BindAddr's port was 0.
	addr := net.JoinHostPort(c.BindAddr, strconv.Itoa(c.BindPort))
	m.mu.Lock()
	r.list, r.addr = list, addr
	m.mu.Unlock()

	seeds, hadOwn := otherSeeds(m.cfg.Seeds, c.BindAddr, c.BindPort, list.LocalNode())
	r.seeds = seeds
	if len(seeds) == 0 {
		return nil
	}
	var last error
	for {
		n, err := joinOnce(ctx, list, seeds)
		switch {
		case err == nil:
			m.log.Debug("gossip: joined", "contacted", n)
			return nil
		case ctx.Err() != nil:
			if last == nil {
				return fmt.Errorf("gossip: join: no seed reachable: %w", ctx.Err())
			}
			return fmt.Errorf("gossip: join: no seed reachable: %w; last error: %s", ctx.Err(), errText(last))
		}
		last = err
		if hadOwn {
			m.log.Debug("gossip: no other seed reachable; founding a cluster", "err", err)
			return nil
		}
		t := time.NewTimer(m.cfg.RetryInterval)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
		}
	}
}

// errText returns the text of err on one line. memberlist's Join returns a multierror, whose text
// lists one error per line after a count; errText joins those errors with "; " instead.
func errText(err error) string {
	var me interface{ WrappedErrors() []error }
	if !errors.As(err, &me) || len(me.WrappedErrors()) == 0 {
		return err.Error()
	}
	texts := make([]string, len(me.WrappedErrors()))
	for i, e := range me.WrappedErrors() {
		texts[i] = e.Error()
	}
	return strings.Join(texts, "; ")
}

// joinOnce calls list.Join(seeds) and returns its result, or ctx.Err() when ctx ends first. A
// Join that ctx interrupts goes on in the background until memberlist's TCPTimeout; its result is
// dropped, and its events change nothing once the run stops.
func joinOnce(ctx context.Context, list *memberlist.Memberlist, seeds []string) (int, error) {
	type result struct {
		n   int
		err error
	}
	ch := make(chan result, 1)
	go func() {
		n, err := list.Join(seeds)
		ch <- result{n, err}
	}()
	select {
	case r := <-ch:
		return r.n, r.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// rejoin calls memberlist's Join through the seeds every interval until Leave halts the run, and
// logs each result at debug (GSP-240). Joining members of the cluster again costs one push/pull
// exchange each; joining members of a cluster that formed separately merges the two.
func (r *run) rejoin(list *memberlist.Memberlist, every time.Duration) {
	defer r.rejoins.Done()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-r.halted.Done():
			return
		case <-t.C:
		}
		n, err := joinOnce(r.halted, list, r.seeds)
		switch {
		case r.halted.Err() != nil:
			return
		case err != nil:
			r.m.log.Debug("gossip: rejoin failed", "err", err)
		default:
			r.m.log.Debug("gossip: rejoined", "contacted", n)
		}
	}
}

// otherSeeds returns seeds without the member's own address, and whether seeds held it. A seed is
// the own address when it is an IP address and port equal to the bound address, or to the
// advertised address of local; a seed without a port has the bound port, as memberlist gives it.
// When gossip is bound to every address, a loopback address with the bound port is also the own
// address. Host names are not resolved, so a seed that names this host is contacted.
func otherSeeds(seeds []string, bindHost string, bindPort int, local *memberlist.Node) (others []string, hadOwn bool) {
	bindIP := net.ParseIP(bindHost)
	for _, s := range seeds {
		if isOwn(s, bindIP, bindPort, local) {
			hadOwn = true
			continue
		}
		others = append(others, s)
	}
	return others, hadOwn
}

// isOwn reports whether seed is the member's own address; see otherSeeds.
func isOwn(seed string, bindIP net.IP, bindPort int, local *memberlist.Node) bool {
	// memberlist accepts "name/address": the address follows the first '/'.
	if _, after, found := strings.Cut(seed, "/"); found {
		seed = after
	}
	host, p, err := net.SplitHostPort(seed)
	if err != nil {
		host, p = strings.Trim(seed, "[]"), strconv.Itoa(bindPort)
	}
	ip := net.ParseIP(host)
	port, perr := strconv.Atoi(p)
	if ip == nil || perr != nil {
		return false
	}
	switch {
	case port == bindPort && (ip.Equal(bindIP) || (bindIP.IsUnspecified() && ip.IsLoopback())):
		return true
	case local != nil && port == int(local.Port) && ip.Equal(local.Addr):
		return true
	}
	return false
}

// Watch returns a channel that holds the current view and receives each later one. The channel
// holds one view, and a newer view replaces one not yet received. Before Join, the view is the
// empty view with Version 1: a Membership that has not joined sees no one. The channel is closed
// when ctx is done and when Leave returns. Watch returns ctx.Err() when ctx is done, and
// tenure.ErrClosed after Leave.
func (m *Membership) Watch(ctx context.Context) (<-chan core.View, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, tenure.ErrClosed
	}
	w := &watch{ch: make(chan core.View, 1)}
	w.ch <- m.view()
	m.watches[w] = struct{}{}
	w.stop = context.AfterFunc(ctx, func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if _, ok := m.watches[w]; ok {
			delete(m.watches, w)
			close(w.ch)
		}
	})
	return w.ch, nil
}

// Leave announces the leave to the cluster, stops gossip, delivers the view without the member
// and then closes every channel Watch returned. It waits for the leave message to go out until
// ctx's deadline, or 5s without one; when the message does not go out it logs a warning, stops
// gossip anyway and returns nil, and the other members detect the leave as a failure. A Join
// still joining is stopped and returns tenure.ErrClosed. Afterwards Join, Watch, SetDraining and
// LeaveAt return tenure.ErrClosed and GossipAddr returns "". Leave returns ctx.Err() when ctx is
// done, and nil otherwise, also before Join and when called again.
func (m *Membership) Leave(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	r := m.cur
	joining := r != nil && !r.joined
	m.mu.Unlock()
	if r != nil && !joining {
		r.halt()
		r.rejoins.Wait()
	}

	if joining {
		// Join sees closed, stops its run and returns.
		r.cancel()
		<-r.done
		r = nil
	}
	if r != nil {
		m.mu.Lock()
		list := r.list
		m.mu.Unlock()
		m.leaveList(list, timeoutOf(ctx, leaveTimeout))
		_ = list.Shutdown()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if r != nil {
		m.cur = nil
		delete(m.nodes, r.self.ID)
		m.publish()
	}
	for w := range m.watches {
		w.stop()
		delete(m.watches, w)
		close(w.ch)
	}
	return nil
}

// timeoutOf returns the time left until ctx's deadline, at least 1ms, or def when ctx has none.
func timeoutOf(ctx context.Context, def time.Duration) time.Duration {
	if d, ok := ctx.Deadline(); ok {
		return max(time.Until(d), time.Millisecond)
	}
	return def
}

// leaveList broadcasts the leave of list's member, waiting up to timeout, and logs a failure at
// warn.
func (m *Membership) leaveList(list *memberlist.Memberlist, timeout time.Duration) {
	if err := list.Leave(timeout); err != nil {
		m.log.Warn("gossip: leave not broadcast", "err", err)
	}
}

// GossipAddr returns the ip:port gossip is bound to, with the port memberlist picked when
// BindAddr's port is 0, or "" before Join has succeeded and after Leave.
func (m *Membership) GossipAddr() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cur == nil || !m.cur.joined {
		return ""
	}
	return m.cur.addr
}

// view returns the latest view, with its own copy of the members. The caller holds mu.
func (m *Membership) view() core.View {
	return core.View{Version: m.version, Members: copyMembers(m.members)}
}

// publish makes nodes, sorted by ID, the members of the view. When member data changed, it moves
// to the next Version and replaces, in every open channel, a view not yet received. It never
// blocks. The caller holds mu.
func (m *Membership) publish() {
	next := slices.SortedFunc(maps.Values(m.nodes), func(a, b core.Member) int {
		return strings.Compare(a.ID, b.ID)
	})
	if slices.EqualFunc(m.members, next, sameData) {
		return
	}
	m.members = next
	m.version++
	for w := range m.watches {
		// Only publish sends, under mu, so after the drain the send does not block.
		select {
		case <-w.ch:
		default:
		}
		w.ch <- m.view()
	}
}

// event applies one event of r: the node n is alive or suspect with its metadata, or, when gone,
// dead or left. A node whose metadata does not decode, or whose ID is not valid, is left out. The
// member's own node always has its latest record: an event about it may carry metadata that
// SetDraining or LeaveAt has replaced since.
func (m *Membership) event(r *run, n *memberlist.Node, gone bool) {
	var (
		mem core.Member
		err error
	)
	if !gone {
		mem, err = decodeMember(n.Name, n.Meta)
		if err == nil {
			err = mem.Validate()
		}
	}
	m.mu.Lock()
	if m.cur != r {
		m.mu.Unlock()
		return
	}
	switch {
	case n.Name == r.self.ID && !gone:
		err = nil
		m.nodes[n.Name] = r.self
	case gone || err != nil:
		delete(m.nodes, n.Name)
	default:
		m.nodes[n.Name] = mem
	}
	if r.joined {
		m.publish()
	}
	m.mu.Unlock()
	if err != nil {
		m.log.Debug("gossip: node left out of the views", "node", n.Name, "err", err)
	}
}

// NotifyAlive rejects a node whose metadata does not decode, or whose ID is not a valid member
// ID: memberlist then never counts it as a peer (GSP-410). A member of the current views is the
// exception: memberlist takes its new metadata, and the update event drops it from the views
// until its data decodes again. Rejecting it would keep it in the views with data it no longer
// has. memberlist calls NotifyAlive under its node lock.
func (r *run) NotifyAlive(n *memberlist.Node) error {
	mem, err := decodeMember(n.Name, n.Meta)
	if err == nil {
		err = mem.Validate()
	}
	if err == nil {
		return nil
	}
	m := r.m
	m.mu.Lock()
	_, listed := m.nodes[n.Name]
	listed = listed && m.cur == r
	m.mu.Unlock()
	if listed {
		return nil
	}
	return err
}

// NotifyConflict logs a node that claims the name of a known node from another address; memberlist
// ignores it, so no view changes (GSP-430).
func (r *run) NotifyConflict(existing, other *memberlist.Node) {
	r.m.log.Error("gossip: name conflict", "name", existing.Name, "existing", existing.Address(), "other", other.Address())
}

// NotifyJoin is memberlist's event of a node that joined.
func (r *run) NotifyJoin(n *memberlist.Node) { r.m.event(r, n, false) }

// NotifyUpdate is memberlist's event of a node whose metadata changed.
func (r *run) NotifyUpdate(n *memberlist.Node) { r.m.event(r, n, false) }

// NotifyLeave is memberlist's event of a node that left or failed.
func (r *run) NotifyLeave(n *memberlist.Node) { r.m.event(r, n, true) }

// NodeMeta returns the encoding of the run's own record.
func (r *run) NodeMeta(int) []byte {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	r.encoded = r.changes
	return encodeMember(r.self)
}

// NotifyMsg ignores user messages: a Membership sends none.
func (r *run) NotifyMsg([]byte) {}

// GetBroadcasts returns no user broadcasts.
func (r *run) GetBroadcasts(int, int) [][]byte { return nil }

// LocalState returns no state for push/pull exchanges.
func (r *run) LocalState(bool) []byte { return nil }

// MergeRemoteState ignores the state of push/pull exchanges.
func (r *run) MergeRemoteState([]byte, bool) {}

// sameData reports whether a and b hold the same member data: Slot is ignored and Meta is
// compared by content.
func sameData(a, b core.Member) bool {
	return a.ID == b.ID && a.Addr == b.Addr && a.Draining == b.Draining &&
		maps.Equal(a.Meta, b.Meta) && a.JoinAt.Equal(b.JoinAt) && a.LeaveAt.Equal(b.LeaveAt)
}

// copyMembers returns a copy of members, Meta maps included, or nil when members is empty.
func copyMembers(members []core.Member) []core.Member {
	if len(members) == 0 {
		return nil
	}
	out := make([]core.Member, len(members))
	for i, mem := range members {
		mem.Meta = maps.Clone(mem.Meta)
		out[i] = mem
	}
	return out
}
