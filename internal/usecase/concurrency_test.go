package usecase

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cepat-Kilat-Teknologi/snmp-olt-zte/config"
	"github.com/Cepat-Kilat-Teknologi/snmp-olt-zte/internal/model"
	"github.com/gosnmp/gosnmp"
)

// This file covers the read-path concurrency and failure-recovery contract that
// singleflight alone cannot provide:
//
//   - per-board/pon read/purge ordering (a purge can never be overwritten by a
//     stale snapshot from a read that started before it);
//   - coalescing of concurrent identical reads into one SNMP walk;
//   - per-OLT Redis-key isolation when several OLTs share one Redis;
//   - SNMP failures surfacing as that OLT's error without polluting an existing
//     cache or pinning an empty value;
//   - forced (?nocache) backfill surviving request cancellation, and backfill
//     failures never turning a successful read into an error;
//   - legacy single-OLT (unprefixed) keys staying unchanged.
//
// Two in-package fakes back these tests: memRedis is a thread-safe, fully
// observable in-memory OnuRedisRepositoryInterface, and gateSNMP is a
// SnmpRepositoryInterface whose walk can be parked mid-flight and whose walk
// count is atomically tracked.

// ---------------------------------------------------------------------------
// memRedis — thread-safe in-memory stand-in for the shared Redis instance
// ---------------------------------------------------------------------------

type memRedis struct {
	mu sync.Mutex

	onuInfo map[string][]model.ONUInfoPerBoard
	onuIDs  map[string][]model.OnuID
	serials map[string][]model.OnuSerialNumber
	details map[string]model.ONUCustomerInfo
	ttls    map[string]time.Duration

	// failOn* inject a one-shot or persistent repository error.
	saveErr   error
	deleteErr error

	// ttlOverride, when non-negative, is returned by GetTTL regardless of the
	// real stored TTL — lets a test force the low-TTL background refresh.
	ttlOverride time.Duration

	saveCalls   atomic.Int64
	deleteCalls atomic.Int64
}

func newMemRedis() *memRedis {
	return &memRedis{
		onuInfo: make(map[string][]model.ONUInfoPerBoard),
		onuIDs:  make(map[string][]model.OnuID),
		serials: make(map[string][]model.OnuSerialNumber),
		details: make(map[string]model.ONUCustomerInfo),
		ttls:    make(map[string]time.Duration),
	}
}

func (m *memRedis) GetOnuIDCtx(_ context.Context, key string) ([]model.OnuID, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.onuIDs[key]
	if !ok {
		return nil, errors.New("memredis: key not found")
	}
	return v, nil
}

func (m *memRedis) SetOnuIDCtx(_ context.Context, key string, seconds int, onuID []model.OnuID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saveCalls.Add(1)
	if m.saveErr != nil {
		return m.saveErr
	}
	m.onuIDs[key] = append([]model.OnuID(nil), onuID...)
	m.ttls[key] = time.Duration(seconds) * time.Second
	return nil
}

func (m *memRedis) DeleteOnuIDCtx(ctx context.Context, key string) error {
	return m.Delete(ctx, key)
}

func (m *memRedis) SaveONUInfoList(_ context.Context, key string, seconds int, list []model.ONUInfoPerBoard) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saveCalls.Add(1)
	if m.saveErr != nil {
		return m.saveErr
	}
	m.onuInfo[key] = append([]model.ONUInfoPerBoard(nil), list...)
	m.ttls[key] = time.Duration(seconds) * time.Second
	return nil
}

func (m *memRedis) GetONUInfoList(_ context.Context, key string) ([]model.ONUInfoPerBoard, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.onuInfo[key]
	if !ok {
		return nil, errors.New("memredis: key not found")
	}
	return v, nil
}

func (m *memRedis) GetOnlyOnuIDCtx(_ context.Context, _ string) ([]model.OnuOnlyID, error) {
	return nil, errors.New("memredis: not implemented")
}

func (m *memRedis) SaveOnlyOnuIDCtx(_ context.Context, _ string, _ int, _ []model.OnuOnlyID) error {
	return nil
}

func (m *memRedis) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deleteCalls.Add(1)
	if m.deleteErr != nil {
		return m.deleteErr
	}
	delete(m.onuInfo, key)
	delete(m.onuIDs, key)
	delete(m.serials, key)
	delete(m.details, key)
	delete(m.ttls, key)
	return nil
}

func (m *memRedis) GetTTL(_ context.Context, key string) (time.Duration, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ttlOverride > 0 {
		return m.ttlOverride, nil
	}
	if ttl, ok := m.ttls[key]; ok {
		return ttl, nil
	}
	return 0, errors.New("memredis: no ttl")
}

func (m *memRedis) SaveONUDetail(_ context.Context, key string, seconds int, detail model.ONUCustomerInfo) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saveCalls.Add(1)
	if m.saveErr != nil {
		return m.saveErr
	}
	m.details[key] = detail
	m.ttls[key] = time.Duration(seconds) * time.Second
	return nil
}

func (m *memRedis) GetONUDetail(_ context.Context, key string) (*model.ONUCustomerInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.details[key]
	if !ok {
		return nil, errors.New("memredis: key not found")
	}
	return &v, nil
}

func (m *memRedis) SaveONUSerialList(_ context.Context, key string, seconds int, list []model.OnuSerialNumber) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.saveCalls.Add(1)
	if m.saveErr != nil {
		return m.saveErr
	}
	m.serials[key] = append([]model.OnuSerialNumber(nil), list...)
	m.ttls[key] = time.Duration(seconds) * time.Second
	return nil
}

func (m *memRedis) GetONUSerialList(_ context.Context, key string) ([]model.OnuSerialNumber, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.serials[key]
	if !ok {
		return nil, errors.New("memredis: key not found")
	}
	return v, nil
}

// --- introspection helpers (test-only, no interface method) ---

func (m *memRedis) hasKey(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, a := m.onuInfo[key]
	_, b := m.onuIDs[key]
	_, c := m.serials[key]
	_, d := m.details[key]
	return a || b || c || d
}

func (m *memRedis) keyCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.onuInfo) + len(m.onuIDs) + len(m.serials) + len(m.details)
}

func (m *memRedis) serialForKey(key string) ([]model.OnuSerialNumber, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.serials[key]
	return v, ok
}

func (m *memRedis) onuInfoForKey(key string) ([]model.ONUInfoPerBoard, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.onuInfo[key]
	return v, ok
}

// ---------------------------------------------------------------------------
// gateSNMP — SNMP fake whose BulkWalk can be parked and whose calls are counted
// ---------------------------------------------------------------------------

type gateSNMP struct {
	walkCount atomic.Int64
	getCount  atomic.Int64

	// walkErr, when non-nil, is returned by every walk (simulates a dead OLT).
	walkErr error
	// emitOne makes a successful walk yield exactly one ONU PDU.
	emitOne bool
	// serial is the OctetString value the Get stub returns for serial reads.
	serial string

	// enter is signaled once per walk as soon as the walk begins. A test can
	// block on it to guarantee a read is mid-flight before starting a purge.
	enter chan struct{}
	// release, when non-nil, blocks every walk until it is closed.
	release chan struct{}

	entered atomic.Int64
}

func newGateSNMP() *gateSNMP {
	return &gateSNMP{enter: make(chan struct{}, 64), serial: "ZTEGC0000001"}
}

func (g *gateSNMP) waitEntered(t *testing.T, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if g.entered.Load() >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d SNMP walk(s) to enter; got %d", want, g.entered.Load())
}

func (g *gateSNMP) BulkWalk(oid string, walkFunc func(gosnmp.SnmpPDU) error) error {
	g.walkCount.Add(1)
	g.entered.Add(1)
	if g.enter != nil {
		g.enter <- struct{}{}
	}
	if g.release != nil {
		<-g.release
	}
	if g.walkErr != nil {
		return g.walkErr
	}
	if g.emitOne {
		if err := walkFunc(gosnmp.SnmpPDU{
			Name: oid + ".1", Type: gosnmp.OctetString, Value: []byte("ONU1"),
		}); err != nil {
			return err
		}
	}
	return nil
}

func (g *gateSNMP) Walk(oid string, walkFunc func(gosnmp.SnmpPDU) error) error {
	return g.BulkWalk(oid, walkFunc)
}

func (g *gateSNMP) Get(oids []string) (*gosnmp.SnmpPacket, error) {
	g.getCount.Add(1)
	return &gosnmp.SnmpPacket{
		Variables: []gosnmp.SnmpPDU{
			{Name: oids[0], Type: gosnmp.OctetString, Value: []byte(g.serial)},
		},
	}, nil
}

func (g *gateSNMP) Ping() error { return nil }
func (g *gateSNMP) Close()      {}

// ---------------------------------------------------------------------------
// shared test config: one valid board/pon (1,1)
// ---------------------------------------------------------------------------

func concurrencyTestConfig() *config.Config {
	cfg := &config.Config{
		OltCfg: config.OltConfig{
			BaseOID1: "1.3.6.1.4.1",
			BaseOID2: "1.3.6.1.4.1",
		},
		CacheCfg: config.CacheConfig{
			ONUInfoTTL:    1800,
			ONUDetailTTL:  900,
			EmptyOnuIDTTL: 300,
		},
		BoardPonMap: make(map[config.BoardPonKey]*config.BoardPonConfig),
	}
	cfg.BoardPonMap[config.BoardPonKey{BoardID: 1, PonID: 1}] = &config.BoardPonConfig{
		OnuIDNameOID:       ".1.1.1",
		OnuTypeOID:         ".1.1.2",
		OnuSerialNumberOID: ".1.1.3",
		OnuRxPowerOID:      ".1.1.4",
		OnuStatusOID:       ".1.1.5",
	}
	return cfg
}

// ===========================================================================
// 1. Read/purge ordering on the same board/pon
// ===========================================================================

// A read that started BEFORE a purge must not write its pre-purge snapshot back
// over the purge. The read holds the board/pon read lock across its whole
// backfill, so the purge (write lock) waits for it, deletes the freshly written
// keys, and the cache ends empty — not silently repopulated with old data.
func TestConcurrency_PurgeWaitsForInFlightReadAndDeletesItsBackfill(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	snmp := newGateSNMP()
	snmp.emitOne = true
	snmp.release = make(chan struct{})

	uc := NewOnuUsecaseForOLT(snmp, store, cfg, "c300a")

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		if _, err := uc.GetByBoardIDAndPonID(context.Background(), 1, 1); err != nil {
			t.Errorf("unexpected read error: %v", err)
		}
	}()

	// Wait until the walk is parked inside the read lock.
	snmp.waitEntered(t, 1)

	purgeDone := make(chan struct{})
	go func() {
		defer close(purgeDone)
		if err := uc.DeleteCache(context.Background(), 1, 1); err != nil {
			t.Errorf("unexpected purge error: %v", err)
		}
	}()

	// The purge must be blocked behind the in-flight read's read lock.
	select {
	case <-purgeDone:
		t.Fatal("purge completed while the read was still mid-flight — no read/purge ordering")
	case <-time.After(100 * time.Millisecond):
	}

	// Release the walk: the read backfills, then releases the read lock, and
	// only then can the purge run and delete what was just written.
	close(snmp.release)
	<-readDone
	<-purgeDone

	infoKey := "olt_c300a_" + GenerateRedisKey(RedisKeyTypeONUInfo, 1, 1)
	if store.hasKey(infoKey) {
		t.Fatalf("stale snapshot survived the purge: %s still present after DeleteCache", infoKey)
	}
	if store.keyCount() != 0 {
		t.Fatalf("purge left %d cache entries for the board/pon; want 0", store.keyCount())
	}
}

// A read issued AFTER a purge must observe the purged state (cache miss -> live
// SNMP), never a snapshot written before the purge.
func TestConcurrency_ReadAfterPurgeSeesPurgedState(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()

	// First request populates the cache.
	primeSNMP := &gateSNMP{enter: make(chan struct{}, 8), emitOne: true}
	uc := NewOnuUsecaseForOLT(primeSNMP, store, cfg, "c300a")
	first, err := uc.GetByBoardIDAndPonID(context.Background(), 1, 1)
	if err != nil || len(first) != 1 {
		t.Fatalf("priming read failed: err=%v len=%d", err, len(first))
	}
	infoKey := "olt_c300a_" + GenerateRedisKey(RedisKeyTypeONUInfo, 1, 1)
	if !store.hasKey(infoKey) {
		t.Fatal("priming read did not populate the cache")
	}

	// Purge.
	if err := uc.DeleteCache(context.Background(), 1, 1); err != nil {
		t.Fatalf("purge failed: %v", err)
	}
	if store.hasKey(infoKey) {
		t.Fatal("cache key still present after purge")
	}

	// The next read must miss the cache and walk SNMP again. A second SNMP fake
	// makes the re-walk observable and returns a changed device state.
	secondSNMP := newGateSNMP()
	secondSNMP.emitOne = true
	uc2 := NewOnuUsecaseForOLT(secondSNMP, store, cfg, "c300a")
	second, err := uc2.GetByBoardIDAndPonID(context.Background(), 1, 1)
	if err != nil {
		t.Fatalf("post-purge read failed: %v", err)
	}
	if len(second) != 1 {
		t.Fatalf("post-purge read returned %d items, want 1", len(second))
	}
	if secondSNMP.walkCount.Load() != 1 {
		t.Errorf("post-purge read did not re-walk SNMP: walkCount=%d, want 1", secondSNMP.walkCount.Load())
	}
}

// All three cache kinds for one board/pon are purged together, and the purge is
// ordered against the serial-list and empty-id reads too.
func TestConcurrency_PurgeClearsAllThreeCacheKinds(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	snmp := newGateSNMP()
	snmp.emitOne = true
	uc := NewOnuUsecaseForOLT(snmp, store, cfg, "c320")

	ctx := context.Background()
	if _, err := uc.GetByBoardIDAndPonID(ctx, 1, 1); err != nil {
		t.Fatalf("onu info read: %v", err)
	}
	if _, err := uc.GetOnuIDAndSerialNumber(ctx, 1, 1); err != nil {
		t.Fatalf("serial list read: %v", err)
	}
	if _, err := uc.GetEmptyOnuID(ctx, 1, 1); err != nil {
		t.Fatalf("empty onu id read: %v", err)
	}
	if store.keyCount() != 3 {
		t.Fatalf("expected 3 populated caches, got %d", store.keyCount())
	}

	if err := uc.DeleteCache(ctx, 1, 1); err != nil {
		t.Fatalf("purge: %v", err)
	}
	if store.keyCount() != 0 {
		t.Fatalf("purge left %d caches behind; all three board/pon caches must clear", store.keyCount())
	}
}

// The low-TTL background refresh runs in its own goroutine and also takes the
// board/pon read lock, so a purge cannot be overwritten by a refresh that
// straddled it. This parks the refresh walk mid-flight, starts a purge, and
// proves the purge waits for the refresh's backfill then deletes its keys.
func TestConcurrency_PurgeOrderedAgainstBackgroundRefresh(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	// Make any cached TTL look "about to expire" so a cache hit spawns the
	// background refresh (threshold = ONUInfoTTL/5 = 360s).
	store.ttlOverride = 60 * time.Second

	// First SNMP fake primes the cache and returns immediately.
	prime := &gateSNMP{enter: make(chan struct{}, 16), emitOne: true}
	uc := NewOnuUsecaseForOLT(prime, store, cfg, "c300a")
	ctx := context.Background()
	if _, err := uc.GetByBoardIDAndPonID(ctx, 1, 1); err != nil {
		t.Fatalf("priming read: %v", err)
	}
	infoKey := "olt_c300a_" + GenerateRedisKey(RedisKeyTypeONUInfo, 1, 1)
	if !store.hasKey(infoKey) {
		t.Fatal("priming read did not populate the cache")
	}

	// Swap in a parkable SNMP fake (test-only, before the refresh-triggering
	// read) so the background refresh's walk can be held mid-flight.
	parked := &gateSNMP{enter: make(chan struct{}, 16), emitOne: true, release: make(chan struct{})}
	ucImpl := uc.(*onuUsecase)
	ucImpl.snmpRepository = parked

	// Cache hit with low TTL triggers refreshONUInfoCache in a goroutine.
	if _, err := uc.GetByBoardIDAndPonID(ctx, 1, 1); err != nil {
		t.Fatalf("low-TTL cached read: %v", err)
	}
	parked.waitEntered(t, 1)

	// Purge must now block behind the refresh's read lock.
	purgeDone := make(chan error, 1)
	go func() { purgeDone <- uc.DeleteCache(ctx, 1, 1) }()
	select {
	case <-purgeDone:
		t.Fatal("purge ran while the background refresh walk was still in flight")
	case <-time.After(100 * time.Millisecond):
	}

	// Let the refresh finish its walk and backfill; the purge then proceeds and
	// deletes the freshly written keys.
	close(parked.release)
	select {
	case err := <-purgeDone:
		if err != nil {
			t.Fatalf("purge after refresh: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("purge did not complete after the background refresh finished")
	}

	// Give any straggler goroutine scheduling a moment, then assert the purge's
	// view is stable (the refresh cannot write again — it was a one-shot walk).
	if store.hasKey(infoKey) {
		t.Fatalf("background refresh backfill survived the purge: %s present", infoKey)
	}
}

// ===========================================================================
// 2. Concurrent identical reads coalesce into one SNMP walk
// ===========================================================================

func TestConcurrency_ConcurrentONUInfoReadsCoalesceToOneWalk(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	snmp := newGateSNMP()
	snmp.emitOne = true
	snmp.release = make(chan struct{})
	uc := NewOnuUsecaseForOLT(snmp, store, cfg, "c300a")

	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			_, errs[i] = uc.GetByBoardIDAndPonID(context.Background(), 1, 1)
		}(i)
	}

	snmp.waitEntered(t, 1)
	close(snmp.release)
	wg.Wait()

	for i, e := range errs {
		if e != nil {
			t.Fatalf("reader %d got error: %v", i, e)
		}
	}
	if got := snmp.walkCount.Load(); got != 1 {
		t.Errorf("expected exactly 1 SNMP walk for %d concurrent reads, got %d", n, got)
	}
	if got := store.saveCalls.Load(); got != 1 {
		t.Errorf("expected exactly 1 cache backfill, got %d", got)
	}
}

func TestConcurrency_ConcurrentSerialReadsCoalesceToOneWalk(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	snmp := newGateSNMP()
	snmp.emitOne = true
	snmp.release = make(chan struct{})
	uc := NewOnuUsecaseForOLT(snmp, store, cfg, "c300a")

	const n = 6
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			if _, err := uc.GetOnuIDAndSerialNumber(context.Background(), 1, 1); err != nil {
				t.Errorf("concurrent serial read: %v", err)
			}
		}()
	}

	snmp.waitEntered(t, 1)
	close(snmp.release)
	wg.Wait()

	if got := snmp.walkCount.Load(); got != 1 {
		t.Errorf("expected 1 coalesced serial walk, got %d", got)
	}
	serialKey := "olt_c300a_board_1_pon_1_serial_list"
	if _, ok := store.serialForKey(serialKey); !ok {
		t.Error("coalesced read did not backfill the serial-list cache")
	}
}

func TestConcurrency_ConcurrentEmptyIDReadsCoalesceToOneWalk(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	snmp := newGateSNMP()
	snmp.emitOne = true
	snmp.release = make(chan struct{})
	uc := NewOnuUsecaseForOLT(snmp, store, cfg, "c300a")

	const n = 5
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			if _, err := uc.GetEmptyOnuID(context.Background(), 1, 1); err != nil {
				t.Errorf("concurrent empty-id read: %v", err)
			}
		}()
	}

	snmp.waitEntered(t, 1)
	close(snmp.release)
	wg.Wait()

	if got := snmp.walkCount.Load(); got != 1 {
		t.Errorf("expected 1 coalesced empty-id walk, got %d", got)
	}
}

// ===========================================================================
// 3. Per-OLT isolation over one shared Redis
// ===========================================================================

// Two OLT instances sharing one Redis must write/read disjoint, correctly
// prefixed keys for the same board/pon — list, serial list and empty-id alike.
func TestMultiOLT_SharedRedis_KeysAreNamespacedPerOLT(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis() // one Redis, shared by both OLTs
	snmpA := newGateSNMP()
	snmpA.emitOne = true
	snmpB := newGateSNMP()
	snmpB.emitOne = true

	ucA := NewOnuUsecaseForOLT(snmpA, store, cfg, "olt-a")
	ucB := NewOnuUsecaseForOLT(snmpB, store, cfg, "olt-b")

	ctx := context.Background()
	for _, uc := range []OnuUseCaseInterface{ucA, ucB} {
		if _, err := uc.GetByBoardIDAndPonID(ctx, 1, 1); err != nil {
			t.Fatalf("onu info: %v", err)
		}
		if _, err := uc.GetOnuIDAndSerialNumber(ctx, 1, 1); err != nil {
			t.Fatalf("serial list: %v", err)
		}
		if _, err := uc.GetEmptyOnuID(ctx, 1, 1); err != nil {
			t.Fatalf("empty ids: %v", err)
		}
	}

	wantKeys := []string{
		"olt_olt-a_" + GenerateRedisKey(RedisKeyTypeONUInfo, 1, 1),
		"olt_olt-a_board_1_pon_1_serial_list",
		"olt_olt-a_" + GenerateRedisKey(RedisKeyTypeEmptyOnuID, 1, 1),
		"olt_olt-b_" + GenerateRedisKey(RedisKeyTypeONUInfo, 1, 1),
		"olt_olt-b_board_1_pon_1_serial_list",
		"olt_olt-b_" + GenerateRedisKey(RedisKeyTypeEmptyOnuID, 1, 1),
	}
	for _, k := range wantKeys {
		if !store.hasKey(k) {
			t.Errorf("expected namespaced key %q in shared Redis", k)
		}
	}
	if store.keyCount() != len(wantKeys) {
		t.Errorf("expected %d disjoint keys, got %d", len(wantKeys), store.keyCount())
	}

	// A purge on OLT-A must delete only OLT-A's keys.
	if err := ucA.DeleteCache(ctx, 1, 1); err != nil {
		t.Fatalf("purge olt-a: %v", err)
	}
	for _, k := range wantKeys[:3] {
		if store.hasKey(k) {
			t.Errorf("OLT-A purge left its own key %q behind", k)
		}
	}
	for _, k := range wantKeys[3:] {
		if !store.hasKey(k) {
			t.Errorf("OLT-A purge deleted another OLT's key %q", k)
		}
	}
}

// When OLT-A's SNMP fails, its request must return an error rather than serving
// OLT-B's cached content (which sits in the same Redis), and must not write
// anything under OLT-A's namespace.
func TestMultiOLT_SNMPFailureDoesNotServeAnotherOLTsCache(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()

	// OLT-B is healthy and populates the shared Redis.
	healthy := newGateSNMP()
	healthy.emitOne = true
	ucB := NewOnuUsecaseForOLT(healthy, store, cfg, "olt-b")
	ctx := context.Background()
	if _, err := ucB.GetOnuIDAndSerialNumber(ctx, 1, 1); err != nil {
		t.Fatalf("healthy OLT-B read: %v", err)
	}
	bKey := "olt_olt-b_board_1_pon_1_serial_list"
	if _, ok := store.serialForKey(bKey); !ok {
		t.Fatal("OLT-B serial cache missing")
	}

	// OLT-A's SNMP is dead and its own cache is empty.
	dead := newGateSNMP()
	dead.walkErr = errors.New("olt-a unreachable")
	ucA := NewOnuUsecaseForOLT(dead, store, cfg, "olt-a")
	if _, err := ucA.GetOnuIDAndSerialNumber(ctx, 1, 1); err == nil {
		t.Fatal("expected OLT-A's SNMP error to surface, got nil (likely served OLT-B's cache)")
	}

	aKey := "olt_olt-a_board_1_pon_1_serial_list"
	if store.hasKey(aKey) {
		t.Fatal("failed OLT-A read wrote a cache entry — failures must not pollute the cache")
	}
	if _, ok := store.serialForKey(bKey); !ok {
		t.Fatal("OLT-B's cache was affected by OLT-A's failure")
	}
}

// The same failure-isolation guarantee for the ONU-info list path.
func TestMultiOLT_SNMPFailureONUInfoKeepsOtherOLTCacheIntact(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()

	healthy := newGateSNMP()
	healthy.emitOne = true
	ucB := NewOnuUsecaseForOLT(healthy, store, cfg, "olt-b")
	ctx := context.Background()
	if _, err := ucB.GetByBoardIDAndPonID(ctx, 1, 1); err != nil {
		t.Fatalf("healthy read: %v", err)
	}

	dead := newGateSNMP()
	dead.walkErr = errors.New("walk timeout")
	ucA := NewOnuUsecaseForOLT(dead, store, cfg, "olt-a")
	if _, err := ucA.GetByBoardIDAndPonID(ctx, 1, 1); err == nil {
		t.Fatal("expected the dead OLT's error to propagate")
	}
	if store.keyCount() != 1 {
		t.Fatalf("failed read changed the shared Redis: keyCount=%d, want only OLT-B's 1 entry", store.keyCount())
	}
}

// ===========================================================================
// 4. Failure recovery: no cache pollution, no pinned empty values
// ===========================================================================

// A failed walk must not overwrite an existing good cache for the same OLT.
func TestFailure_FailedWalkDoesNotOverwriteExistingCache(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()

	healthy := newGateSNMP()
	healthy.emitOne = true
	uc := NewOnuUsecaseForOLT(healthy, store, cfg, "c300a")
	ctx := context.Background()
	good, err := uc.GetOnuIDAndSerialNumber(ctx, 1, 1)
	if err != nil || len(good) != 1 {
		t.Fatalf("priming read: err=%v len=%d", err, len(good))
	}
	key := "olt_c300a_board_1_pon_1_serial_list"
	before, ok := store.serialForKey(key)
	if !ok {
		t.Fatal("priming read did not cache the serial list")
	}

	// The OLT then goes down. Every subsequent forced/cold read must error and
	// leave the previously cached value untouched.
	dead := newGateSNMP()
	dead.walkErr = errors.New("snmp timeout")
	ucDead := NewOnuUsecaseForOLT(dead, store, cfg, "c300a")
	for i := 0; i < 3; i++ {
		if _, err := ucDead.GetOnuIDAndSerialNumber(WithNoCache(ctx), 1, 1); err == nil {
			t.Fatalf("iteration %d: expected SNMP error", i)
		}
	}
	after, ok := store.serialForKey(key)
	if !ok || len(after) != len(before) || after[0].SerialNumber != before[0].SerialNumber {
		t.Fatalf("existing cache was polluted by failed walks: before=%v after=%v", before, after)
	}
}

// An SNMP walk that returns no ONUs (without an error) must not be cached: the
// next read retries SNMP instead of being pinned to an empty value.
func TestFailure_EmptyWalkResultIsNotCached(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()

	emptySNMP := newGateSNMP() // emitOne=false -> successful walk, zero PDUs
	uc := NewOnuUsecaseForOLT(emptySNMP, store, cfg, "c300a")
	ctx := context.Background()

	list, err := uc.GetByBoardIDAndPonID(ctx, 1, 1)
	if err != nil {
		t.Fatalf("empty walk read: %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("expected empty list, got %d", len(list))
	}
	infoKey := "olt_c300a_" + GenerateRedisKey(RedisKeyTypeONUInfo, 1, 1)
	if store.hasKey(infoKey) {
		t.Fatal("empty ONU-info walk was cached — later reads would be pinned to an empty value")
	}

	serials, err := uc.GetOnuIDAndSerialNumber(ctx, 1, 1)
	if err != nil {
		t.Fatalf("empty serial walk: %v", err)
	}
	if len(serials) != 0 {
		t.Fatalf("expected empty serial list, got %d", len(serials))
	}
	serialKey := "olt_c300a_board_1_pon_1_serial_list"
	if store.hasKey(serialKey) {
		t.Fatal("empty serial-list walk was cached")
	}

	// A subsequent read walks SNMP again rather than serving a cached empty.
	secondSNMP := newGateSNMP()
	secondSNMP.emitOne = true
	uc2 := NewOnuUsecaseForOLT(secondSNMP, store, cfg, "c300a")
	recovered, err := uc2.GetOnuIDAndSerialNumber(ctx, 1, 1)
	if err != nil {
		t.Fatalf("retry read: %v", err)
	}
	if len(recovered) != 1 {
		t.Fatalf("retry after empty walk returned %d items, want 1 (device recovered)", len(recovered))
	}
	if secondSNMP.walkCount.Load() != 1 {
		t.Errorf("retry did not re-walk SNMP; walkCount=%d", secondSNMP.walkCount.Load())
	}
}

// A transient SNMP failure must not leave a poison marker: once the device
// recovers, the next read succeeds and repopulates the cache normally.
func TestFailure_RecoverAfterTransientSNMPFailure(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	ctx := context.Background()

	dead := newGateSNMP()
	dead.walkErr = errors.New("transient timeout")
	ucDead := NewOnuUsecaseForOLT(dead, store, cfg, "c300a")
	if _, err := ucDead.GetByBoardIDAndPonID(ctx, 1, 1); err == nil {
		t.Fatal("expected first read to fail")
	}
	if store.keyCount() != 0 {
		t.Fatalf("failed read left %d cache entries; want none", store.keyCount())
	}

	alive := newGateSNMP()
	alive.emitOne = true
	ucAlive := NewOnuUsecaseForOLT(alive, store, cfg, "c300a")
	recovered, err := ucAlive.GetByBoardIDAndPonID(ctx, 1, 1)
	if err != nil {
		t.Fatalf("read after recovery: %v", err)
	}
	if len(recovered) != 1 {
		t.Fatalf("expected 1 ONU after recovery, got %d", len(recovered))
	}
	infoKey := "olt_c300a_" + GenerateRedisKey(RedisKeyTypeONUInfo, 1, 1)
	if _, ok := store.onuInfoForKey(infoKey); !ok {
		t.Fatal("successful recovery read did not repopulate the cache")
	}
}

// A cache-write failure must not turn a successful SNMP read into an error
// response; the live data is returned and the next read simply retries.
func TestFailure_CacheBackfillErrorStillReturnsSuccess(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	store.saveErr = errors.New("redis down")

	snmp := newGateSNMP()
	snmp.emitOne = true
	uc := NewOnuUsecaseForOLT(snmp, store, cfg, "c300a")

	serials, err := uc.GetOnuIDAndSerialNumber(context.Background(), 1, 1)
	if err != nil {
		t.Fatalf("backfill failure must not fail the read, got %v", err)
	}
	if len(serials) != 1 {
		t.Fatalf("expected the live result (1 serial), got %d", len(serials))
	}

	info, err := uc.GetByBoardIDAndPonID(context.Background(), 1, 1)
	if err != nil {
		t.Fatalf("ONU-info read must survive a cache write failure, got %v", err)
	}
	if len(info) != 1 {
		t.Fatalf("expected the live ONU list, got %d", len(info))
	}
}

// ===========================================================================
// 5. Forced refresh (?nocache) and request cancellation
// ===========================================================================

// When the original request is canceled mid forced-refresh, the SNMP work that
// already completed must still backfill the cache (the save uses a detached
// context), and a backfill failure must not convert the successful read into an
// error.
func TestNoCache_CanceledRequestStillBackfillsCompletedWalk(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	snmp := newGateSNMP()
	snmp.emitOne = true
	snmp.release = make(chan struct{})
	uc := NewOnuUsecaseForOLT(snmp, store, cfg, "c300a")

	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		list []model.OnuSerialNumber
		err  error
	}
	resCh := make(chan result, 1)
	go func() {
		l, e := uc.GetOnuIDAndSerialNumber(WithNoCache(ctx), 1, 1)
		resCh <- result{l, e}
	}()

	// Wait until the walk is in flight, then cancel the originating request
	// before releasing the walk to complete.
	snmp.waitEntered(t, 1)
	cancel()
	close(snmp.release)

	select {
	case r := <-resCh:
		if r.err != nil {
			t.Fatalf("completed walk must still return success after cancellation: %v", r.err)
		}
		if len(r.list) != 1 {
			t.Fatalf("expected the completed result, got %d items", len(r.list))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("read did not return after the walk completed")
	}

	serialKey := "olt_c300a_board_1_pon_1_serial_list"
	var cached []model.OnuSerialNumber
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if v, ok := store.serialForKey(serialKey); ok {
			cached = v
			break
		}
		time.Sleep(time.Millisecond)
	}
	if cached == nil {
		t.Fatal("completed SNMP result was not backfilled after the request was canceled")
	}
	if len(cached) != 1 || cached[0].SerialNumber != "ZTEGC0000001" {
		t.Fatalf("backfilled cache mismatch: %+v", cached)
	}
}

// Backfill failing on a forced refresh must still return the live success.
func TestNoCache_BackfillFailureDoesNotTurnSuccessIntoError(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	store.saveErr = errors.New("redis unavailable")
	snmp := newGateSNMP()
	snmp.emitOne = true
	uc := NewOnuUsecaseForOLT(snmp, store, cfg, "c300a")

	list, err := uc.GetOnuIDAndSerialNumber(WithNoCache(context.Background()), 1, 1)
	if err != nil {
		t.Fatalf("forced refresh must succeed despite backfill failure: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("expected live result of 1, got %d", len(list))
	}
}

// ?nocache must bypass the existing cache, re-walk SNMP, and replace the cached
// snapshot with fresh data — while a normal request keeps serving the cache.
func TestNoCache_ForcesFreshSNMPWalkAndRefreshesCache(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	key := "olt_c300a_board_1_pon_1_serial_list"

	// Prime with serial "OLD".
	prime := newGateSNMP()
	prime.emitOne = true
	prime.serial = "OLD-SN"
	uc := NewOnuUsecaseForOLT(prime, store, cfg, "c300a")
	if _, err := uc.GetOnuIDAndSerialNumber(context.Background(), 1, 1); err != nil {
		t.Fatalf("prime: %v", err)
	}
	if v, _ := store.serialForKey(key); v[0].SerialNumber != "OLD-SN" {
		t.Fatalf("priming cache mismatch: %+v", v)
	}

	// Device now reports "NEW".
	fresh := newGateSNMP()
	fresh.emitOne = true
	fresh.serial = "NEW-SN"
	ucFresh := NewOnuUsecaseForOLT(fresh, store, cfg, "c300a")

	// Plain request: cache hit, no SNMP walk.
	cached, err := ucFresh.GetOnuIDAndSerialNumber(context.Background(), 1, 1)
	if err != nil {
		t.Fatalf("cached read: %v", err)
	}
	if cached[0].SerialNumber != "OLD-SN" || fresh.walkCount.Load() != 0 {
		t.Fatalf("plain read should hit the cache; serial=%s walks=%d", cached[0].SerialNumber, fresh.walkCount.Load())
	}

	// Forced request: bypasses cache, walks, backfills.
	forced, err := ucFresh.GetOnuIDAndSerialNumber(WithNoCache(context.Background()), 1, 1)
	if err != nil {
		t.Fatalf("forced read: %v", err)
	}
	if forced[0].SerialNumber != "NEW-SN" {
		t.Fatalf("forced read returned stale serial %q", forced[0].SerialNumber)
	}
	if fresh.walkCount.Load() != 1 {
		t.Errorf("forced read should walk once, got %d", fresh.walkCount.Load())
	}
	if v, _ := store.serialForKey(key); v[0].SerialNumber != "NEW-SN" {
		t.Fatalf("cache was not refreshed by the forced read: %+v", v)
	}
}

// ===========================================================================
// 6. Legacy single-OLT (unprefixed) behavior must stay unchanged
// ===========================================================================

func TestLegacy_UnprefixedKeysAndReadsStillWork(t *testing.T) {
	cfg := concurrencyTestConfig()
	store := newMemRedis()
	snmp := newGateSNMP()
	snmp.emitOne = true
	uc := NewOnuUsecase(snmp, store, cfg) // no OLT id -> legacy namespace
	ctx := context.Background()

	if _, err := uc.GetByBoardIDAndPonID(ctx, 1, 1); err != nil {
		t.Fatalf("legacy onu info: %v", err)
	}
	if _, err := uc.GetOnuIDAndSerialNumber(ctx, 1, 1); err != nil {
		t.Fatalf("legacy serials: %v", err)
	}
	if _, err := uc.GetEmptyOnuID(ctx, 1, 1); err != nil {
		t.Fatalf("legacy empty ids: %v", err)
	}

	legacyKeys := []string{
		GenerateRedisKey(RedisKeyTypeONUInfo, 1, 1),
		"board_1_pon_1_serial_list",
		GenerateRedisKey(RedisKeyTypeEmptyOnuID, 1, 1),
	}
	for _, k := range legacyKeys {
		if !store.hasKey(k) {
			t.Errorf("legacy unprefixed key %q missing", k)
		}
	}
	if leaked := prefixedKeys(store); len(leaked) != 0 {
		t.Fatalf("legacy OLT wrote prefixed keys: %v", leaked)
	}

	if err := uc.DeleteCache(ctx, 1, 1); err != nil {
		t.Fatalf("legacy purge: %v", err)
	}
	if store.keyCount() != 0 {
		t.Fatalf("legacy purge left %d entries", store.keyCount())
	}
}

// prefixedKeys reports any stored key carrying the olt_ namespace, which the
// legacy default OLT must never produce.
func prefixedKeys(m *memRedis) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for k := range m.onuInfo {
		if len(k) > 4 && k[:4] == "olt_" {
			out = append(out, k)
		}
	}
	for k := range m.serials {
		if len(k) > 4 && k[:4] == "olt_" {
			out = append(out, k)
		}
	}
	for k := range m.onuIDs {
		if len(k) > 4 && k[:4] == "olt_" {
			out = append(out, k)
		}
	}
	return out
}

// ===========================================================================
// 7. Coordinator unit behavior: independent scopes, R/W mutual exclusion
// ===========================================================================

func TestBoardPonCoordinator_ScopesAreIndependent(t *testing.T) {
	c := newBoardPonCoordinator()

	// Different board/pon scopes: holding one write lock must not block another.
	release1 := c.write(1, 1)
	got := make(chan struct{})
	go func() {
		release2 := c.read(2, 3)
		close(got)
		release2()
	}()
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("different board/pon scopes blocked each other")
	}
	release1()

	// Same scope: write excludes a concurrent read until released.
	releaseW := c.write(1, 1)
	blocked := make(chan struct{})
	go func() {
		releaseR := c.read(1, 1)
		close(blocked)
		releaseR()
	}()
	select {
	case <-blocked:
		t.Fatal("read acquired the lock while a writer held it")
	case <-time.After(50 * time.Millisecond):
	}
	releaseW()
	select {
	case <-blocked:
	case <-time.After(2 * time.Second):
		t.Fatal("read stayed blocked after the writer released")
	}
}

func TestBoardPonCoordinator_SharedReadLocks(t *testing.T) {
	c := newBoardPonCoordinator()
	releaseA := c.read(1, 1)
	got := make(chan struct{})
	go func() {
		releaseB := c.read(1, 1)
		close(got)
		releaseB()
	}()
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("concurrent read locks were not shared")
	}
	releaseA()
}

// Sanity: the namespaced key builder stays the single source of truth used by
// the read and purge paths in these tests.
func TestBoardPonCoordinator_NamespacedKeyShape(t *testing.T) {
	uc := NewOnuUsecaseForOLT(newGateSNMP(), newMemRedis(), concurrencyTestConfig(), "c300a").(*onuUsecase)
	cases := map[string]string{
		GenerateRedisKey(RedisKeyTypeONUInfo, 1, 1):      "olt_c300a_board_1_pon_1",
		GenerateRedisKey(RedisKeyTypeEmptyOnuID, 1, 1):   "olt_c300a_board_1_pon_1_empty_onu_id",
		fmt.Sprintf("board_%d_pon_%d_serial_list", 1, 1): "olt_c300a_board_1_pon_1_serial_list",
	}
	for base, want := range cases {
		if got := uc.cacheKey(base); got != want {
			t.Errorf("cacheKey(%q) = %q, want %q", base, got, want)
		}
	}
}
