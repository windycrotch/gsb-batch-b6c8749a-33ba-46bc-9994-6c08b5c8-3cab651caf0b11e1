package scheduler

/**
 * scheduler.go - schedule operations on backends and manages them
 *
 * @author Yaroslav Pogrebnyak <yyyaroslav@gmail.com>
 */

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/discovery"
	"github.com/yyyar/gobetween/healthcheck"
	"github.com/yyyar/gobetween/logging"
	"github.com/yyyar/gobetween/metrics"
	"github.com/yyyar/gobetween/stats"
	"github.com/yyyar/gobetween/stats/counters"
)

/**
 * ErrDraining is returned by TakeBackend after the server has started
 * shutting down. No new backend slots are reserved once draining begins;
 * slots already reserved remain valid for the duration of the drain.
 */
var ErrDraining = errors.New("scheduler is draining, no new backend connections will be elected")

/**
 * Backend Operation action
 */
type OpAction int

/**
 * Constants for backend operation
 */
const (
	IncrementConnection OpAction = iota
	DecrementConnection
	IncrementRefused
	IncrementTx
	IncrementRx
	// ConfirmConnection converts a reserved slot (election -> dial in
	// progress) into an established active connection after dial success.
	ConfirmConnection
	// ReleaseReservation returns a slot reserved at election time when the
	// backend dial failed before the connection could be established.
	ReleaseReservation
)

/**
 * Operation on backend
 */
type Op struct {
	target core.Target
	op     OpAction
	param  interface{}
}

/**
 * Request to elect backend
 */
type ElectRequest struct {
	Context  core.Context
	Response chan core.Backend
	Err      chan error
}

/**
 * Scheduler
 */
type Scheduler struct {

	/* Balancer impl */
	Balancer core.Balancer

	/* Discovery impl */
	Discovery *discovery.Discovery

	/* Healthcheck impl */
	Healthcheck *healthcheck.Healthcheck

	/* ----- backends ------*/

	/* Current cached backends map */
	backends map[core.Target]*core.Backend

	/* Stats */
	StatsHandler *stats.Handler

	/* draining is set once the owning TCP server starts its shutdown drain;
	 * while set, HandleBackendElect rejects new elections so no new slots
	 * are reserved after stop begins. */
	draining atomic.Bool

	/* ----- channels ----- */

	/* Backend operation channel */
	ops chan Op

	/* Stop channel */
	stop chan bool

	/* Elect backend channel */
	elect chan ElectRequest

	/* Backend snapshot query channel (serializes reads with backend state) */
	backendsQuery chan chan []core.Backend

	/* done is closed when the scheduler actor goroutine has exited. */
	done chan struct{}
}

/**
 * Start scheduler
 */
func (this *Scheduler) Start() {

	log := logging.For("scheduler")

	log.Info("Starting scheduler ", this.StatsHandler.Name)

	this.ops = make(chan Op)
	this.elect = make(chan ElectRequest)
	this.stop = make(chan bool)
	this.backendsQuery = make(chan chan []core.Backend)
	this.done = make(chan struct{})
	this.backends = make(map[core.Target]*core.Backend)

	this.Discovery.Start()
	this.Healthcheck.Start()

	// backends stats pusher ticker
	backendsPushTicker := time.NewTicker(2 * time.Second)

	/**
	 * Goroutine updates and manages backends
	 */
	go func() {
		defer close(this.done)

		for {
			select {

			/* ----- discovery ----- */

			// handle newly discovered backends
			case backends := <-this.Discovery.Discover():
				this.HandleBackendsUpdate(backends)
				this.Healthcheck.In <- this.Targets()
				this.StatsHandler.BackendsCounter.In <- this.Targets()

			/* ------ healthcheck ----- */

			// handle backend healthcheck result
			case checkResult := <-this.Healthcheck.Out:
				this.HandleBackendLiveChange(checkResult.Target, checkResult.Status == healthcheck.Healthy)

			/* ----- stats ----- */

			// push current backends to stats handler
			case <-backendsPushTicker.C:
				this.StatsHandler.Backends <- this.Backends()

			// handle new bandwidth stats of a backend
			case bs := <-this.StatsHandler.BackendsCounter.Out:
				this.HandleBackendStatsChange(bs.Target, &bs)

			/* ----- operations ----- */

			// handle backend operation
			case op := <-this.ops:
				this.HandleOp(op)

			// elect backend
			case electReq := <-this.elect:
				this.HandleBackendElect(electReq)

			// serve a serialized backend snapshot read
			case query := <-this.backendsQuery:
				query <- this.Backends()

			/* ----- stop ----- */

			// handle scheduler stop
			case <-this.stop:
				log.Info("Stopping scheduler ", this.StatsHandler.Name)
				backendsPushTicker.Stop()
				this.Discovery.Stop()
				this.Healthcheck.Stop()
				metrics.RemoveServer(fmt.Sprintf("%s", this.StatsHandler.Name), this.backends)
				return
			}
		}
	}()
}

/**
 * Returns targets of current backends
 */
func (this *Scheduler) Targets() []core.Target {

	keys := make([]core.Target, 0, len(this.backends))
	for k := range this.backends {
		keys = append(keys, k)
	}

	return keys
}

/**
 * Return current backends
 */
func (this *Scheduler) Backends() []core.Backend {

	backends := make([]core.Backend, 0, len(this.backends))
	for _, b := range this.backends {
		backends = append(backends, *b)
	}

	return backends
}

/**
 * BackendsSnapshot returns a copy of the current backends with their stats.
 * The read is executed by the scheduler goroutine (via backendsQuery) so it
 * is synchronized with election reservations and connection ops.
 *
 * After the scheduler actor has stopped (during/after Server.Stop) the query
 * channel has no receiver; in that case the final map state is returned
 * directly, since the actor no longer mutates it.
 */
func (this *Scheduler) BackendsSnapshot() []core.Backend {
	query := make(chan []core.Backend)
	select {
	case this.backendsQuery <- query:
		return <-query
	case <-this.done:
		return this.Backends()
	}
}

/**
 * Updated backend stats
 */
func (this *Scheduler) HandleBackendStatsChange(target core.Target, bs *counters.BandwidthStats) {

	backend, ok := this.backends[target]
	if !ok {
		logging.For("scheduler").Warn("No backends for checkResult ", target)
		return
	}

	backend.Stats.RxBytes = bs.RxTotal
	backend.Stats.TxBytes = bs.TxTotal
	backend.Stats.RxSecond = bs.RxSecond
	backend.Stats.TxSecond = bs.TxSecond

	metrics.ReportHandleBackendStatsChange(fmt.Sprintf("%s", this.StatsHandler.Name), target, this.backends)
}

/**
 * Updated backend live status
 */
func (this *Scheduler) HandleBackendLiveChange(target core.Target, live bool) {

	backend, ok := this.backends[target]
	if !ok {
		logging.For("scheduler").Warn("No backends for checkResult ", target)
		return
	}

	backend.Stats.Live = live

	metrics.ReportHandleBackendLiveChange(fmt.Sprintf("%s", this.StatsHandler.Name), target, live)
}

/**
 * Update backends map
 */
func (this *Scheduler) HandleBackendsUpdate(backends []core.Backend) {

	// first mark all existing backends as not discovered
	for _, b := range this.backends {
		b.Stats.Discovered = false
	}

	for _, b := range backends {
		oldB, ok := this.backends[b.Target]

		if ok {
			// if we have this backend, update it's discovery properties
			oldB.MergeFrom(b)
			// mark found backend as discovered
			oldB.Stats.Discovered = true
			continue
		}

		b := b // b has to be local variable in order to make unique pointers
		b.Stats.Discovered = true
		this.backends[b.Target] = &b

		b.Stats.Live = this.Healthcheck.InitialBackendHealthCheckStatus() == healthcheck.Healthy
	}

	//remove not discovered backends without active or reserved connections
	for t, b := range this.backends {
		if b.Stats.Discovered || b.Stats.ActiveConnections > 0 || b.Stats.ReservedConnections > 0 {
			continue
		}

		metrics.RemoveBackend(this.StatsHandler.Name, b)

		delete(this.backends, t)
	}
}

/**
 * Perform backend election
 *
 * Election and slot reservation happen atomically in the scheduler goroutine:
 * the MaxConnectionsMiddleware filters using active + reserved slots, and the
 * elected backend's reservation counter is incremented before the result is
 * returned. This guarantees that concurrent elections cannot all observe
 * the same free quota window between selection and dial success.
 */
func (this *Scheduler) HandleBackendElect(req ElectRequest) {

	// Once the server is draining, no new slots may be reserved for waiting
	// connections. Connections that already hold a reservation are unaffected
	// and their slots are released through the normal op paths.
	if this.draining.Load() {
		req.Err <- ErrDraining
		return
	}

	// Filter only live and discovered backends
	var backends []*core.Backend
	for _, b := range this.backends {

		if !b.Stats.Live {
			continue
		}

		if !b.Stats.Discovered {
			continue
		}

		backends = append(backends, b)
	}

	// Elect backend
	backend, err := this.Balancer.Elect(req.Context, backends)
	if err != nil {
		req.Err <- err
		return
	}

	// Reserve the max_connections slot for the whole "selected -> dial
	// succeeded" window. The quota check in MaxConnectionsMiddleware counts
	// ReservedConnections, so subsequent elections see this slot as occupied.
	backend.Stats.ReservedConnections++

	req.Response <- *backend
}

/**
 * BeginDrain marks the scheduler as draining. After this call no further
 * backend elections (and thus no new slot reservations) are accepted.
 * Already reserved slots continue to be tracked and released via
 * ConfirmConnection / ReleaseReservation / DecrementConnection.
 */
func (this *Scheduler) BeginDrain() {
	this.draining.Store(true)
}

/**
 * Draining reports whether the scheduler is in draining state.
 */
func (this *Scheduler) Draining() bool {
	return this.draining.Load()
}

/**
 * Handle operation on the backend
 */
func (this *Scheduler) HandleOp(op Op) {

	// Increment global counter, even if
	// backend for this count may be out of discovery pool
	switch op.op {
	case IncrementTx:
		this.StatsHandler.Traffic <- core.ReadWriteCount{CountWrite: op.param.(uint), Target: op.target}
		return
	case IncrementRx:
		this.StatsHandler.Traffic <- core.ReadWriteCount{CountRead: op.param.(uint), Target: op.target}
		return
	}

	log := logging.For("scheduler")

	backend, ok := this.backends[op.target]
	if !ok {
		log.Warn("Trying op ", op.op, " on not tracked target ", op.target)
		return
	}

	switch op.op {
	case IncrementRefused:
		backend.Stats.RefusedConnections++
	case IncrementConnection:
		backend.Stats.ActiveConnections++
		backend.Stats.TotalConnections++
	case DecrementConnection:
		if backend.Stats.ActiveConnections > 0 {
			backend.Stats.ActiveConnections--
		} else {
			log.Warn("DecrementConnection for ", op.target, " with zero active connections")
		}
	case ConfirmConnection:
		// Reservation -> established connection: the occupied slot is
		// carried over from ReservedConnections to ActiveConnections.
		if backend.Stats.ReservedConnections > 0 {
			backend.Stats.ReservedConnections--
		} else {
			log.Warn("ConfirmConnection for ", op.target, " without a reserved slot")
		}
		backend.Stats.ActiveConnections++
		backend.Stats.TotalConnections++
	case ReleaseReservation:
		// Dial failed (or reservation was aborted) before the connection
		// was established: give the reserved slot back.
		if backend.Stats.ReservedConnections > 0 {
			backend.Stats.ReservedConnections--
		} else {
			log.Warn("ReleaseReservation for ", op.target, " with zero reserved slots")
		}
	default:
		log.Warn("Don't know how to handle op ", op.op)
	}

	metrics.ReportHandleOp(fmt.Sprintf("%s", this.StatsHandler.Name), op.target, this.backends)
}

/**
 * Stop scheduler
 */
func (this *Scheduler) Stop() {
	this.stop <- true
}

/**
 * Take elect backend for proxying
 */
func (this *Scheduler) TakeBackend(context core.Context) (*core.Backend, error) {
	r := ElectRequest{context, make(chan core.Backend), make(chan error)}
	this.elect <- r
	select {
	case err := <-r.Err:
		return nil, err
	case backend := <-r.Response:
		return &backend, nil
	}
}

/**
 * Increment connection refused count for backend
 */
func (this *Scheduler) IncrementRefused(backend core.Backend) {
	this.ops <- Op{backend.Target, IncrementRefused, nil}
}

/**
 * Increment backend connection counter
 */
func (this *Scheduler) IncrementConnection(backend core.Backend) {
	this.ops <- Op{backend.Target, IncrementConnection, nil}
}

/**
 * ConfirmConnection marks the reservation taken at election as an
 * established connection after a successful backend dial.
 */
func (this *Scheduler) ConfirmConnection(backend core.Backend) {
	this.ops <- Op{backend.Target, ConfirmConnection, nil}
}

/**
 * ReleaseReservation releases the slot reserved at election time when the
 * backend dial failed or the connection was aborted before establishment.
 */
func (this *Scheduler) ReleaseReservation(backend core.Backend) {
	this.ops <- Op{backend.Target, ReleaseReservation, nil}
}

/**
 * Decrement backends connection counter
 */
func (this *Scheduler) DecrementConnection(backend core.Backend) {
	this.ops <- Op{backend.Target, DecrementConnection, nil}
}

/**
 * Increment Rx stats for backend
 */
func (this *Scheduler) IncrementRx(backend core.Backend, c uint) {
	this.ops <- Op{backend.Target, IncrementRx, c}
}

/**
 * Increment Tx stats for backends
 */
func (this *Scheduler) IncrementTx(backend core.Backend, c uint) {
	this.ops <- Op{backend.Target, IncrementTx, c}
}
