package service

import (
	"context"
	"testing"
	"time"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/repository"
)

func newTestServices(t *testing.T) (*Services, *repository.Store) {
	t.Helper()
	db, err := repository.Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store := repository.NewStore(db)
	return New(store), store
}

func seedBookAndBorrower(t *testing.T, svc *Services, totalCopies int) (bookID, borrowerID int64) {
	t.Helper()
	ctx := context.Background()

	author := &models.Author{Name: "Test Author"}
	if err := svc.Authors.Create(ctx, author); err != nil {
		t.Fatalf("create author: %v", err)
	}
	book := &models.Book{Title: "Test Book", AuthorID: author.ID, TotalCopies: totalCopies}
	if err := svc.Books.Create(ctx, book); err != nil {
		t.Fatalf("create book: %v", err)
	}
	borrower := &models.Borrower{Name: "Test Borrower", Email: "borrower@example.com"}
	if err := svc.Borrowers.Create(ctx, borrower); err != nil {
		t.Fatalf("create borrower: %v", err)
	}
	return book.ID, borrower.ID
}

func TestLoanService_BorrowAndReturn(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	if err != nil {
		t.Fatalf("Borrow failed: %v", err)
	}
	if loan.Status(time.Now().UTC()) != models.LoanStatusActive {
		t.Errorf("expected active loan, got %s", loan.Status(time.Now().UTC()))
	}
	wantDue := loan.BorrowedAt.Add(DefaultLoanPeriod)
	if !loan.DueAt.Equal(wantDue) {
		t.Errorf("expected default 14-day due date %v, got %v", wantDue, loan.DueAt)
	}

	book, err := svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 0 {
		t.Errorf("expected 0 available copies after borrowing the only copy, got %d", book.AvailableCopies)
	}

	returned, err := svc.Loans.Return(ctx, loan.ID)
	if err != nil {
		t.Fatalf("Return failed: %v", err)
	}
	if returned.Status(time.Now().UTC()) != models.LoanStatusReturned {
		t.Errorf("expected returned status, got %s", returned.Status(time.Now().UTC()))
	}

	book, err = svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 1 {
		t.Errorf("expected available copies restored to 1 after return, got %d", book.AvailableCopies)
	}
}

func TestLoanService_Borrow_NoCopiesAvailable(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	if _, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0); err != nil {
		t.Fatalf("first borrow should succeed: %v", err)
	}

	// Use a *different* borrower for the second attempt so the failure is
	// unambiguously "no copies" and not the per-borrower quota (this test
	// seeds a single borrower, whose quota isn't exhausted by one loan).
	otherBorrower := &models.Borrower{Name: "Other Borrower", Email: "other@example.com"}
	if err := svc.Borrowers.Create(ctx, otherBorrower); err != nil {
		t.Fatalf("create other borrower: %v", err)
	}

	_, err := svc.Loans.Borrow(ctx, bookID, otherBorrower.ID, 0)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Fatalf("expected a conflict apperror for the second borrow with no copies left, got %v", err)
	}

	// The failed borrow must not have left a half-committed state: the
	// book's available_copies must still read exactly 0, not -1.
	book, err := svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 0 {
		t.Errorf("expected available copies to remain 0 (not go negative), got %d", book.AvailableCopies)
	}
}

func TestLoanService_Borrow_NonexistentBookOrBorrower(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	_, borrowerID := seedBookAndBorrower(t, svc, 1)

	_, err := svc.Loans.Borrow(ctx, 9999, borrowerID, 0)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeNotFound {
		t.Errorf("expected not-found apperror for nonexistent book, got %v", err)
	}
}

func TestLoanService_Return_AlreadyReturned(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	if err != nil {
		t.Fatalf("borrow failed: %v", err)
	}
	if _, err := svc.Loans.Return(ctx, loan.ID); err != nil {
		t.Fatalf("first return failed: %v", err)
	}

	_, err = svc.Loans.Return(ctx, loan.ID)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Errorf("expected conflict apperror on double-return, got %v", err)
	}
}

func TestLoanService_Get(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	if err != nil {
		t.Fatalf("borrow failed: %v", err)
	}

	got, err := svc.Loans.Get(ctx, loan.ID)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.ID != loan.ID {
		t.Errorf("expected loan %d, got %+v", loan.ID, got)
	}
}

func TestLoanService_Get_NotFound(t *testing.T) {
	svc, _ := newTestServices(t)
	_, err := svc.Loans.Get(context.Background(), 9999)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeNotFound {
		t.Errorf("expected a not-found apperror, got %v", err)
	}
}

func TestLoanService_OverdueStatus(t *testing.T) {
	svc, store := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	// Borrow's loanPeriod<=0 guard means "use the default period" — it
	// can't be used to backdate a due date, so seed an already-overdue
	// loan directly through the repository (below the service's sane-
	// input policy) to exercise the List(Status: overdue) filter itself.
	l := &models.Loan{BookID: bookID, BorrowerID: borrowerID, BorrowedAt: time.Now().UTC().Add(-48 * time.Hour), DueAt: time.Now().UTC().Add(-time.Hour)}
	if err := store.Loans.Create(ctx, l); err != nil {
		t.Fatalf("seed overdue loan: %v", err)
	}
	if err := store.Books.DecrementAvailable(ctx, bookID); err != nil {
		t.Fatalf("decrement available copies: %v", err)
	}

	if got := l.Status(time.Now().UTC()); got != models.LoanStatusOverdue {
		t.Errorf("expected overdue status for a past-due loan, got %s", got)
	}

	page, err := svc.Loans.List(ctx, LoanListParams{Status: models.LoanStatusOverdue})
	if err != nil {
		t.Fatalf("list overdue loans: %v", err)
	}
	if page.TotalItems != 1 || page.Items[0].ID != l.ID {
		t.Errorf("expected the overdue-filtered list to contain exactly this loan, got %+v", page)
	}

	activePage, err := svc.Loans.List(ctx, LoanListParams{Status: models.LoanStatusActive})
	if err != nil {
		t.Fatalf("list active loans: %v", err)
	}
	if activePage.TotalItems != 0 {
		t.Errorf("expected 0 active (non-overdue) loans, got %d", activePage.TotalItems)
	}
}

// seedOutstandingLoan inserts an unreturned loan directly through the
// repository (bypassing the service's lending rules) and claims a copy
// for it, so tests can set up states the public API can't produce
// directly, such as an already-overdue loan.
func seedOutstandingLoan(t *testing.T, store *repository.Store, bookID, borrowerID int64, dueAt time.Time) *models.Loan {
	t.Helper()
	ctx := context.Background()
	l := &models.Loan{
		BookID:     bookID,
		BorrowerID: borrowerID,
		BorrowedAt: dueAt.Add(-DefaultLoanPeriod),
		DueAt:      dueAt,
	}
	if err := store.Loans.Create(ctx, l); err != nil {
		t.Fatalf("seed loan: %v", err)
	}
	if err := store.Books.DecrementAvailable(ctx, bookID); err != nil {
		t.Fatalf("claim a copy for the seeded loan: %v", err)
	}
	return l
}

// TestLoanService_Borrow_QuotaExceeded proves the per-borrower cap on
// unreturned loans is enforced: the Nth+1 borrow is rejected with a
// conflict even though copies remain on the shelf.
func TestLoanService_Borrow_QuotaExceeded(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, MaxOutstandingLoans+1)

	var firstLoanID int64
	for i := 0; i < MaxOutstandingLoans; i++ {
		loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
		if err != nil {
			t.Fatalf("borrow %d/%d should succeed: %v", i+1, MaxOutstandingLoans, err)
		}
		if i == 0 {
			firstLoanID = loan.ID
		}
	}

	book, err := svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 1 {
		t.Fatalf("expected exactly one copy left before the over-quota attempt, got %d", book.AvailableCopies)
	}

	_, err = svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Fatalf("expected a conflict apperror once the quota is reached, got %v", err)
	}

	// The rejected borrow must not have consumed the remaining copy.
	book, err = svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 1 {
		t.Errorf("expected the over-quota borrow to leave availability untouched at 1, got %d", book.AvailableCopies)
	}

	// Returning one loan frees a quota slot, so borrowing succeeds again.
	if _, err := svc.Loans.Return(ctx, firstLoanID); err != nil {
		t.Fatalf("return an outstanding loan: %v", err)
	}
	if _, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0); err != nil {
		t.Errorf("expected borrowing to succeed after freeing a quota slot: %v", err)
	}
}

// TestLoanService_Borrow_BlockedByOverdueAndClearedOnReturn proves a
// borrower with an overdue, unreturned loan is blocked, and that
// returning that loan automatically lifts the block — the condition is
// derived from live timestamps, not a stored flag that needs resetting.
func TestLoanService_Borrow_BlockedByOverdueAndClearedOnReturn(t *testing.T) {
	svc, store := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 2)

	overdue := seedOutstandingLoan(t, store, bookID, borrowerID, time.Now().UTC().Add(-time.Hour))

	_, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Fatalf("expected a conflict apperror while an overdue loan is outstanding, got %v", err)
	}

	// Return the overdue loan, which should clear the block.
	if _, err := svc.Loans.Return(ctx, overdue.ID); err != nil {
		t.Fatalf("return the overdue loan: %v", err)
	}

	if _, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0); err != nil {
		t.Fatalf("expected borrowing to succeed after returning the overdue loan: %v", err)
	}
}

// TestLoanService_Borrow_ConcurrentLastCopy races two borrowers for the
// single remaining copy of a book. Exactly one must win; the other must
// get a conflict. Availability must never go negative or double-claim.
func TestLoanService_Borrow_ConcurrentLastCopy(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerA := seedBookAndBorrower(t, svc, 1)
	borrowerB := &models.Borrower{Name: "Borrower B", Email: "b@example.com"}
	if err := svc.Borrowers.Create(ctx, borrowerB); err != nil {
		t.Fatalf("create second borrower: %v", err)
	}

	type result struct {
		loan *models.Loan
		err  error
	}
	const racers = 8
	results := make(chan result, racers)
	start := make(chan struct{})
	for i := 0; i < racers; i++ {
		borrower := borrowerA
		if i%2 == 1 {
			borrower = borrowerB.ID
		}
		go func(borrowerID int64) {
			<-start
			loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
			results <- result{loan, err}
		}(borrower)
	}
	close(start)

	var successes, conflicts int
	for i := 0; i < racers; i++ {
		r := <-results
		switch {
		case r.err == nil:
			successes++
		default:
			appErr, ok := apperror.As(r.err)
			if !ok || appErr.Code != apperror.CodeConflict {
				t.Errorf("loser should get a conflict, got %v", r.err)
				continue
			}
			conflicts++
		}
	}
	if successes != 1 || conflicts != racers-1 {
		t.Errorf("expected exactly 1 success and %d conflicts, got %d successes and %d conflicts",
			racers-1, successes, conflicts)
	}

	book, err := svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 0 {
		t.Errorf("expected available copies to be exactly 0 after the race, got %d", book.AvailableCopies)
	}
}

// TestLoanService_Return_DoubleReturnDoesNotAddCopies proves the
// duplicate-return rejection also protects availability: the second
// return is a 409 and does not bump available_copies past total_copies.
func TestLoanService_Return_DoubleReturnDoesNotAddCopies(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 2)

	loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	if err != nil {
		t.Fatalf("borrow: %v", err)
	}
	if _, err := svc.Loans.Return(ctx, loan.ID); err != nil {
		t.Fatalf("first return: %v", err)
	}

	_, err = svc.Loans.Return(ctx, loan.ID)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Fatalf("expected a conflict apperror on the second return, got %v", err)
	}

	book, err := svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 2 {
		t.Errorf("expected available copies to stay at 2 (never above total), got %d", book.AvailableCopies)
	}
}

// TestLoanService_Remind covers the reminder lifecycle: an overdue loan
// can be reminded, the reminder is idempotent (same timestamp, same
// result on repeat), status is unchanged, and returned or not-yet-due
// loans are rejected.
func TestLoanService_Remind(t *testing.T) {
	svc, store := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 2)

	overdue := seedOutstandingLoan(t, store, bookID, borrowerID, time.Now().UTC().Add(-time.Hour))

	reminded, err := svc.Loans.Remind(ctx, overdue.ID)
	if err != nil {
		t.Fatalf("Remind on an overdue loan should succeed: %v", err)
	}
	if reminded.RemindedAt == nil {
		t.Fatal("expected remindedAt to be set after a successful reminder")
	}
	if got := reminded.Status(time.Now().UTC()); got != models.LoanStatusOverdue {
		t.Errorf("reminding must not change status; expected overdue, got %s", got)
	}
	if reminded.ReturnedAt != nil {
		t.Error("reminding must never set returnedAt")
	}

	// Repeating the reminder is idempotent: same timestamp, still overdue.
	again, err := svc.Loans.Remind(ctx, overdue.ID)
	if err != nil {
		t.Fatalf("repeat Remind should succeed idempotently: %v", err)
	}
	if !again.RemindedAt.Equal(*reminded.RemindedAt) {
		t.Errorf("repeat remind changed remindedAt from %v to %v", *reminded.RemindedAt, *again.RemindedAt)
	}
	if got := again.Status(time.Now().UTC()); got != models.LoanStatusOverdue {
		t.Errorf("repeat remind must not change status; expected overdue, got %s", got)
	}

	// A returned loan cannot be reminded.
	if _, err := svc.Loans.Return(ctx, overdue.ID); err != nil {
		t.Fatalf("return the reminded loan: %v", err)
	}
	_, err = svc.Loans.Remind(ctx, overdue.ID)
	if appErr, ok := apperror.As(err); !ok || appErr.Code != apperror.CodeConflict {
		t.Errorf("expected a conflict apperror reminding a returned loan, got %v", err)
	}

	// A not-yet-due loan cannot be reminded.
	fresh, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	if err != nil {
		t.Fatalf("borrow a fresh loan: %v", err)
	}
	_, err = svc.Loans.Remind(ctx, fresh.ID)
	if appErr, ok := apperror.As(err); !ok || appErr.Code != apperror.CodeConflict {
		t.Errorf("expected a conflict apperror reminding a not-yet-overdue loan, got %v", err)
	}

	// Reminding a nonexistent loan is a not-found, not a conflict.
	_, err = svc.Loans.Remind(ctx, 9999)
	if appErr, ok := apperror.As(err); !ok || appErr.Code != apperror.CodeNotFound {
		t.Errorf("expected a not-found apperror for a nonexistent loan, got %v", err)
	}
}
