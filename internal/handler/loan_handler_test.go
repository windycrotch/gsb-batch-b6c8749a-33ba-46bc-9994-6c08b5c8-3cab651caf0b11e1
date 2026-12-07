package handler_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/service"
)

// loanEnvelope is the subset of a loan response these tests inspect.
type loanEnvelope struct {
	Data struct {
		ID         int64   `json:"id"`
		BookID     int64   `json:"bookId"`
		BorrowerID int64   `json:"borrowerId"`
		ReturnedAt *string `json:"returnedAt"`
		RemindedAt *string `json:"remindedAt"`
		Reminded   bool    `json:"reminded"`
		Status     string  `json:"status"`
	} `json:"data"`
}

func decodeLoan(t *testing.T, rr *httptest.ResponseRecorder) loanEnvelope {
	t.Helper()
	var env loanEnvelope
	if err := json.Unmarshal(rr.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode loan response: %v (body: %s)", err, rr.Body.String())
	}
	return env
}

// createBookWithCopies is createTestBook with a configurable copy count.
func createBookWithCopies(t *testing.T, r http.Handler, token string, authorID int64, title string, copies int) int64 {
	t.Helper()
	rr := doRequest(t, r, http.MethodPost, "/api/v1/books", token, map[string]any{
		"title": title, "authorId": authorID, "totalCopies": copies,
	})
	if rr.Code != http.StatusCreated {
		t.Fatalf("create book failed: %d %s", rr.Code, rr.Body.String())
	}
	var env struct {
		Data struct {
			ID int64 `json:"id"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &env)
	return env.Data.ID
}

func TestRemind_RequiresAuth(t *testing.T) {
	r := newTestRouter(t)
	rr := doRequest(t, r, http.MethodPost, "/api/v1/loans/1/remind", "", nil)
	if rr.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 without a token, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestRemind_OverdueLoanAndIdempotency(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	ctx := context.Background()

	authorID := createTestAuthor(t, r, token, "Remind Author")
	bookID := createBookWithCopies(t, r, token, authorID, "Overdue Book", 2)
	borrowerID := createTestBorrower(t, r, token, "Reminder Target", "remind@example.com")

	// Seed an already-overdue loan below the service layer: the public
	// borrow endpoint can't produce one on demand.
	now := time.Now().UTC()
	overdue := &models.Loan{
		BookID: bookID, BorrowerID: borrowerID,
		BorrowedAt: now.Add(-48 * time.Hour), DueAt: now.Add(-time.Hour),
	}
	if err := store.Loans.Create(ctx, overdue); err != nil {
		t.Fatalf("seed overdue loan: %v", err)
	}

	rr := doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(overdue.ID)+"/remind", token, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 reminding an overdue loan, got %d: %s", rr.Code, rr.Body.String())
	}
	first := decodeLoan(t, rr)
	if !first.Data.Reminded || first.Data.RemindedAt == nil {
		t.Fatalf("expected the response to show the loan reminded, got %+v", first.Data)
	}
	if first.Data.Status != string(models.LoanStatusOverdue) {
		t.Errorf("reminding must not change status; expected overdue, got %q", first.Data.Status)
	}
	if first.Data.ReturnedAt != nil {
		t.Error("reminding must never set returnedAt")
	}

	// The reminder must also show up in the single-loan read (public).
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/loans/"+itoa(overdue.ID), "", nil); rr.Code != http.StatusOK {
		t.Fatalf("get loan: %d %s", rr.Code, rr.Body.String())
	} else if got := decodeLoan(t, rr); !got.Data.Reminded {
		t.Error("expected GET /loans/{id} to reflect the reminder")
	}

	// ...and in the list, which also proves the status filter still
	// classifies a reminded loan as overdue (the flag doesn't change
	// which bucket it belongs to).
	rr = doRequest(t, r, http.MethodGet, "/api/v1/loans?status=overdue", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("list overdue: %d %s", rr.Code, rr.Body.String())
	}
	var list struct {
		Data []struct {
			ID       int64  `json:"id"`
			Reminded bool   `json:"reminded"`
			Status   string `json:"status"`
		} `json:"data"`
		Meta struct {
			Pagination struct{ TotalItems int } `json:"pagination"`
		} `json:"meta"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &list)
	if list.Meta.Pagination.TotalItems != 1 || len(list.Data) != 1 {
		t.Fatalf("expected exactly one overdue loan in the list, got %d: %s", list.Meta.Pagination.TotalItems, rr.Body.String())
	}
	if list.Data[0].ID != overdue.ID || !list.Data[0].Reminded {
		t.Errorf("expected the listed overdue loan to be the reminded one, got %+v", list.Data[0])
	}
	if list.Data[0].Status != "overdue" {
		t.Errorf("expected the reminded loan to still be listed as overdue, got %q", list.Data[0].Status)
	}

	// Repeat remind: 200 again, same reminder timestamp, still no returnedAt.
	rr = doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(overdue.ID)+"/remind", token, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("expected a repeat remind to return 200 idempotently, got %d: %s", rr.Code, rr.Body.String())
	}
	second := decodeLoan(t, rr)
	if second.Data.RemindedAt == nil || *second.Data.RemindedAt != *first.Data.RemindedAt {
		t.Errorf("repeat remind changed remindedAt from %v to %v", first.Data.RemindedAt, second.Data.RemindedAt)
	}
	if second.Data.Status != "overdue" || second.Data.ReturnedAt != nil {
		t.Errorf("repeat remind must leave status/returnedAt untouched, got %+v", second.Data)
	}
}

func TestRemind_Conflicts(t *testing.T) {
	r, _ := newTestRouterWithStore(t)
	token := login(t, r)

	authorID := createTestAuthor(t, r, token, "Conflict Author")
	bookID := createBookWithCopies(t, r, token, authorID, "Conflict Book", 2)
	borrowerID := createTestBorrower(t, r, token, "Conflict Borrower", "conflict@example.com")

	// An active (not overdue) loan: borrowing normally yields this.
	rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusCreated {
		t.Fatalf("borrow: %d %s", rr.Code, rr.Body.String())
	}
	active := decodeLoan(t, rr)

	rr = doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(active.Data.ID)+"/remind", token, nil)
	if rr.Code != http.StatusConflict {
		t.Errorf("expected 409 reminding a not-yet-overdue loan, got %d: %s", rr.Code, rr.Body.String())
	}

	// An already-returned loan must also be a 409.
	if rr := doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(active.Data.ID)+"/return", token, nil); rr.Code != http.StatusOK {
		t.Fatalf("return: %d %s", rr.Code, rr.Body.String())
	}
	rr = doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(active.Data.ID)+"/remind", token, nil)
	if rr.Code != http.StatusConflict {
		t.Errorf("expected 409 reminding a returned loan, got %d: %s", rr.Code, rr.Body.String())
	}

	// A nonexistent loan is a 404, not a 409.
	rr = doRequest(t, r, http.MethodPost, "/api/v1/loans/999999/remind", token, nil)
	if rr.Code != http.StatusNotFound {
		t.Errorf("expected 404 reminding a nonexistent loan, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestBorrow_BlockedByOverdueAndRestoredAfterReturn(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	ctx := context.Background()

	authorID := createTestAuthor(t, r, token, "Overdue Gate Author")
	bookID := createBookWithCopies(t, r, token, authorID, "Gate Book", 2)
	borrowerID := createTestBorrower(t, r, token, "Gate Borrower", "gate@example.com")

	now := time.Now().UTC()
	overdue := &models.Loan{
		BookID: bookID, BorrowerID: borrowerID,
		BorrowedAt: now.Add(-48 * time.Hour), DueAt: now.Add(-time.Hour),
	}
	if err := store.Loans.Create(ctx, overdue); err != nil {
		t.Fatalf("seed overdue loan: %v", err)
	}
	if err := store.Books.DecrementAvailable(ctx, bookID); err != nil {
		t.Fatalf("claim a copy: %v", err)
	}

	rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusConflict {
		t.Fatalf("expected 409 borrowing with an overdue loan outstanding, got %d: %s", rr.Code, rr.Body.String())
	}

	// Returning the overdue loan lifts the block.
	if rr := doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(overdue.ID)+"/return", token, nil); rr.Code != http.StatusOK {
		t.Fatalf("return overdue loan: %d %s", rr.Code, rr.Body.String())
	}
	rr = doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusCreated {
		t.Errorf("expected borrowing to succeed after returning the overdue loan, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestBorrow_QuotaEnforcedOverHTTP(t *testing.T) {
	r, _ := newTestRouterWithStore(t)
	token := login(t, r)

	authorID := createTestAuthor(t, r, token, "Quota Author")
	bookID := createBookWithCopies(t, r, token, authorID, "Quota Book", 8)
	borrowerID := createTestBorrower(t, r, token, "Quota Borrower", "quota@example.com")

	var lastID int64
	for i := 0; i < service.MaxOutstandingLoans; i++ {
		rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
		if rr.Code != http.StatusCreated {
			t.Fatalf("borrow %d should succeed: %d %s", i+1, rr.Code, rr.Body.String())
		}
		lastID = decodeLoan(t, rr).Data.ID
	}
	rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusConflict {
		t.Fatalf("expected 409 once the quota is reached, got %d: %s", rr.Code, rr.Body.String())
	}

	// Availability must be untouched by the rejected attempt.
	rr = doRequest(t, r, http.MethodGet, "/api/v1/books/"+itoa(bookID), "", nil)
	var book struct {
		Data struct {
			AvailableCopies int `json:"availableCopies"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &book)
	if book.Data.AvailableCopies != 3 {
		t.Errorf("expected 3 of 8 copies left after 5 borrows and one rejection, got %d", book.Data.AvailableCopies)
	}

	// Freeing a slot with a return allows another borrow.
	if rr := doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(lastID)+"/return", token, nil); rr.Code != http.StatusOK {
		t.Fatalf("return: %d %s", rr.Code, rr.Body.String())
	}
	rr = doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusCreated {
		t.Errorf("expected borrowing to succeed after freeing a quota slot, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestBorrow_ConcurrentLastCopyOverHTTP(t *testing.T) {
	r, _ := newTestRouterWithStore(t)
	token := login(t, r)

	authorID := createTestAuthor(t, r, token, "Race Author")
	bookID := createBookWithCopies(t, r, token, authorID, "Race Book", 1)
	b1 := createTestBorrower(t, r, token, "Race One", "race1@example.com")
	b2 := createTestBorrower(t, r, token, "Race Two", "race2@example.com")

	const racers = 10
	type result struct {
		code int
		body string
	}
	results := make(chan result, racers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		borrowerID := b1
		if i%2 == 1 {
			borrowerID = b2
		}
		wg.Add(1)
		go func(borrowerID int64) {
			defer wg.Done()
			<-start
			rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
			results <- result{rr.Code, rr.Body.String()}
		}(borrowerID)
	}
	close(start)
	wg.Wait()
	close(results)

	var successes, conflicts int
	for res := range results {
		switch res.code {
		case http.StatusCreated:
			successes++
		case http.StatusConflict:
			conflicts++
		default:
			t.Errorf("unexpected status %d: %s", res.code, res.body)
		}
	}
	if successes != 1 || conflicts != racers-1 {
		t.Errorf("expected exactly 1 winner and %d conflicts, got %d/%d", racers-1, successes, conflicts)
	}

	rr := doRequest(t, r, http.MethodGet, "/api/v1/books/"+itoa(bookID), "", nil)
	var book struct {
		Data struct {
			AvailableCopies int `json:"availableCopies"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &book)
	if book.Data.AvailableCopies != 0 {
		t.Errorf("expected available copies to end at exactly 0, got %d", book.Data.AvailableCopies)
	}
}

func TestReturn_DoubleReturnOverHTTP(t *testing.T) {
	r, _ := newTestRouterWithStore(t)
	token := login(t, r)

	authorID := createTestAuthor(t, r, token, "Return Author")
	bookID := createBookWithCopies(t, r, token, authorID, "Return Book", 2)
	borrowerID := createTestBorrower(t, r, token, "Return Borrower", "return@example.com")

	rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusCreated {
		t.Fatalf("borrow: %d %s", rr.Code, rr.Body.String())
	}
	loanID := decodeLoan(t, rr).Data.ID

	if rr := doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(loanID)+"/return", token, nil); rr.Code != http.StatusOK {
		t.Fatalf("first return: %d %s", rr.Code, rr.Body.String())
	}
	rr = doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(loanID)+"/return", token, nil)
	if rr.Code != http.StatusConflict {
		t.Fatalf("expected 409 on a second return, got %d: %s", rr.Code, rr.Body.String())
	}

	rr = doRequest(t, r, http.MethodGet, "/api/v1/books/"+itoa(bookID), "", nil)
	var book struct {
		Data struct {
			AvailableCopies int `json:"availableCopies"`
			TotalCopies     int `json:"totalCopies"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &book)
	if book.Data.AvailableCopies != book.Data.TotalCopies {
		t.Errorf("expected available copies to be back at total (%d), got %d", book.Data.TotalCopies, book.Data.AvailableCopies)
	}
	if book.Data.AvailableCopies > book.Data.TotalCopies {
		t.Errorf("available copies exceeded total: %d > %d", book.Data.AvailableCopies, book.Data.TotalCopies)
	}
}
