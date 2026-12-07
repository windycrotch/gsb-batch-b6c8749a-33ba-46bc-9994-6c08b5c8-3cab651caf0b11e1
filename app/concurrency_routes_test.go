package app

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/Cepat-Kilat-Teknologi/snmp-olt-zte/internal/handler"
	"github.com/Cepat-Kilat-Teknologi/snmp-olt-zte/internal/model"
)

// dispatchRecordingUsecase records which OLT-scoped usecase handled each call, so an
// HTTP test can assert that requests routed to /olt/{id}/... always reach the
// usecase bound to that same OLT and never another OLT's stack.
type dispatchRecordingUsecase struct {
	*mockOnuUsecase
	id          string
	mu          sync.Mutex
	listCalls   int
	deleteCalls int
	serialCalls int
	emptyCalls  int

	// block, when non-nil, parks every ONU-info read until closed — used to hold
	// a read in flight while a purge request arrives.
	block chan struct{}
}

func (r *dispatchRecordingUsecase) GetByBoardIDAndPonID(_ context.Context, _, _ int) ([]model.ONUInfoPerBoard, error) {
	r.mu.Lock()
	r.listCalls++
	block := r.block
	r.mu.Unlock()
	if block != nil {
		<-block
	}
	return []model.ONUInfoPerBoard{{Board: 1, PON: 1, ID: 1, Name: "ONU-" + r.id}}, nil
}

func (r *dispatchRecordingUsecase) GetOnuIDAndSerialNumber(_ context.Context, _, _ int) ([]model.OnuSerialNumber, error) {
	r.mu.Lock()
	r.serialCalls++
	r.mu.Unlock()
	return []model.OnuSerialNumber{{Board: 1, PON: 1, ID: 1, SerialNumber: "SN-" + r.id}}, nil
}

func (r *dispatchRecordingUsecase) GetEmptyOnuID(_ context.Context, _, _ int) ([]model.OnuID, error) {
	r.mu.Lock()
	r.emptyCalls++
	r.mu.Unlock()
	return []model.OnuID{{Board: 1, PON: 1, ID: 99}}, nil
}

func (r *dispatchRecordingUsecase) DeleteCache(_ context.Context, _, _ int) error {
	r.mu.Lock()
	r.deleteCalls++
	r.mu.Unlock()
	return nil
}

// TestHTTP_PerOLTRoutesDispatchToTheMatchingUsecase drives the real router with
// interleaved requests for two OLTs and proves each read/purge is handled by the
// usecase whose OLT id matches the URL — no cross-OLT dispatch even under
// concurrent load.
func TestHTTP_PerOLTRoutesDispatchToTheMatchingUsecase(t *testing.T) {
	t.Setenv("API_KEY", "") // auth disabled

	ucA := &dispatchRecordingUsecase{mockOnuUsecase: &mockOnuUsecase{}, id: "a"}
	ucB := &dispatchRecordingUsecase{mockOnuUsecase: &mockOnuUsecase{}, id: "b"}
	olts := []oltRoute{
		{id: "olt-a", handler: handler.NewOnuHandler(ucA), boardPons: map[int]int{1: 16}},
		{id: "olt-b", handler: handler.NewOnuHandler(ucB), boardPons: map[int]int{1: 16}},
	}
	router := loadRoutesMulti(olts, "olt-a", nil, nil, "")

	paths := []string{
		"/api/v1/olt/olt-a/board/1/pon/1",
		"/api/v1/olt/olt-a/board/1/pon/1/onu_id_sn",
		"/api/v1/olt/olt-a/board/1/pon/1/onu_id/empty",
		"/api/v1/olt/olt-b/board/1/pon/1",
		"/api/v1/olt/olt-b/board/1/pon/1/onu_id_sn",
		"/api/v1/olt/olt-b/board/1/pon/1/onu_id/empty",
	}

	var wg sync.WaitGroup
	for round := 0; round < 5; round++ {
		for _, p := range paths {
			wg.Add(1)
			go func(path string) {
				defer wg.Done()
				req := httptest.NewRequest(http.MethodGet, path, nil)
				rr := httptest.NewRecorder()
				router.ServeHTTP(rr, req)
				if rr.Code != http.StatusOK {
					t.Errorf("GET %s: status=%d body=%s", path, rr.Code, rr.Body.String())
				}
			}(p)
		}
	}
	wg.Wait()

	// Five rounds each of list/serial/empty per OLT.
	if ucA.listCalls != 5 || ucA.serialCalls != 5 || ucA.emptyCalls != 5 {
		t.Errorf("OLT-A dispatch counts = list:%d sn:%d empty:%d, want 5/5/5", ucA.listCalls, ucA.serialCalls, ucA.emptyCalls)
	}
	if ucB.listCalls != 5 || ucB.serialCalls != 5 || ucB.emptyCalls != 5 {
		t.Errorf("OLT-B dispatch counts = list:%d sn:%d empty:%d, want 5/5/5", ucB.listCalls, ucB.serialCalls, ucB.emptyCalls)
	}
}

// TestHTTP_ConcurrentReadAndPurgeBothSucceedOnSameBoardPon fires a parked read
// and a purge at the same board/pon concurrently through the full router. The
// purge must not error while the read is in flight; once the read is released
// both requests complete 200, proving the read/purge coordination does not
// deadlock the HTTP path.
func TestHTTP_ConcurrentReadAndPurgeBothSucceedOnSameBoardPon(t *testing.T) {
	t.Setenv("API_KEY", "")

	uc := &dispatchRecordingUsecase{
		mockOnuUsecase: &mockOnuUsecase{},
		id:             "a",
		block:          make(chan struct{}),
	}
	olts := []oltRoute{
		{id: "olt-a", handler: handler.NewOnuHandler(uc), boardPons: map[int]int{1: 16}},
	}
	router := loadRoutesMulti(olts, "olt-a", nil, nil, "")

	readStarted := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		close(readStarted)
		req := httptest.NewRequest(http.MethodGet, "/api/v1/olt/olt-a/board/1/pon/1", nil)
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Errorf("read: status=%d body=%s", rr.Code, rr.Body.String())
		}
	}()

	go func() {
		defer wg.Done()
		<-readStarted
		// Give the read a moment to enter the usecase, then purge. The mock does
		// not itself block on a lock, but this exercises router/handler
		// concurrency; usecase-level lock ordering is covered in
		// internal/usecase/concurrency_test.go.
		req := httptest.NewRequest(http.MethodDelete, "/api/v1/olt/olt-a/board/1/pon/1/cache/clear", nil)
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Errorf("purge: status=%d body=%s", rr.Code, rr.Body.String())
		}
	}()

	// Release the parked read; both goroutines then finish.
	close(uc.block)
	wg.Wait()

	if uc.listCalls != 1 || uc.deleteCalls != 1 {
		t.Errorf("calls = list:%d delete:%d, want 1/1", uc.listCalls, uc.deleteCalls)
	}
}

// TestHTTP_PurgeOnOneOLTLeavesTheOtherOLTAlone verifies at the routing layer
// that a DELETE against OLT-A only ever invokes OLT-A's purge.
func TestHTTP_PurgeOnOneOLTLeavesTheOtherOLTAlone(t *testing.T) {
	t.Setenv("API_KEY", "")

	ucA := &dispatchRecordingUsecase{mockOnuUsecase: &mockOnuUsecase{}, id: "a"}
	ucB := &dispatchRecordingUsecase{mockOnuUsecase: &mockOnuUsecase{}, id: "b"}
	olts := []oltRoute{
		{id: "olt-a", handler: handler.NewOnuHandler(ucA), boardPons: map[int]int{1: 16}},
		{id: "olt-b", handler: handler.NewOnuHandler(ucB), boardPons: map[int]int{1: 16}},
	}
	router := loadRoutesMulti(olts, "olt-a", nil, nil, "")

	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodDelete, "/api/v1/olt/olt-a/board/1/pon/1/cache/clear", nil)
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("purge %d: status=%d", i, rr.Code)
		}
	}
	if ucA.deleteCalls != 3 {
		t.Errorf("OLT-A purge calls = %d, want 3", ucA.deleteCalls)
	}
	if ucB.deleteCalls != 0 {
		t.Errorf("OLT-B received %d purges intended for OLT-A", ucB.deleteCalls)
	}
}
