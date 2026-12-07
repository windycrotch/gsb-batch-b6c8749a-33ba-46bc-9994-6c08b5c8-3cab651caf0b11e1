package repository

import (
	"context"
	"testing"
	"time"

	"Library-Management-Backend/internal/models"
)

func seedBorrower(t *testing.T, store *Store, email string) *models.Borrower {
	t.Helper()
	b := &models.Borrower{Name: "Borrower", Email: email}
	if err := store.Borrowers.Create(context.Background(), b); err != nil {
		t.Fatalf("create borrower: %v", err)
	}
	return b
}

func TestLoanRepository_GetByID_NotFound(t *testing.T) {
	store := newTestDB(t)
	if _, err := store.Loans.GetByID(context.Background(), 9999); err != ErrNotFound {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

func TestLoanRepository_Create_UnknownBookOrBorrower(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	borrower := seedBorrower(t, store, "x@example.com")

	err := store.Loans.Create(ctx, &models.Loan{BookID: 9999, BorrowerID: borrower.ID, DueAt: time.Now()})
	if err == nil {
		t.Error("expected an error creating a loan for a nonexistent book")
	}
}

func TestLoanRepository_List_FilterByBookAndBorrower(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author := seedAuthor(t, store, "Author")

	book1 := &models.Book{Title: "Book 1", AuthorID: author.ID, TotalCopies: 2}
	book2 := &models.Book{Title: "Book 2", AuthorID: author.ID, TotalCopies: 2}
	if err := store.Books.Create(ctx, book1); err != nil {
		t.Fatalf("create book1: %v", err)
	}
	if err := store.Books.Create(ctx, book2); err != nil {
		t.Fatalf("create book2: %v", err)
	}
	borrowerA := seedBorrower(t, store, "a@example.com")
	borrowerB := seedBorrower(t, store, "b@example.com")

	mustLoan := func(bookID, borrowerID int64) {
		t.Helper()
		l := &models.Loan{BookID: bookID, BorrowerID: borrowerID, BorrowedAt: time.Now().UTC(), DueAt: time.Now().UTC().Add(24 * time.Hour)}
		if err := store.Loans.Create(ctx, l); err != nil {
			t.Fatalf("create loan: %v", err)
		}
	}
	mustLoan(book1.ID, borrowerA.ID)
	mustLoan(book1.ID, borrowerB.ID)
	mustLoan(book2.ID, borrowerA.ID)

	byBook, total, err := store.Loans.List(ctx, LoanFilter{BookID: book1.ID}, 10, 0)
	if err != nil {
		t.Fatalf("list by book: %v", err)
	}
	if total != 2 || len(byBook) != 2 {
		t.Errorf("expected 2 loans for book1, got total=%d len=%d", total, len(byBook))
	}

	byBorrower, total, err := store.Loans.List(ctx, LoanFilter{BorrowerID: borrowerA.ID}, 10, 0)
	if err != nil {
		t.Fatalf("list by borrower: %v", err)
	}
	if total != 2 || len(byBorrower) != 2 {
		t.Errorf("expected 2 loans for borrowerA, got total=%d len=%d", total, len(byBorrower))
	}

	combined, total, err := store.Loans.List(ctx, LoanFilter{BookID: book1.ID, BorrowerID: borrowerA.ID}, 10, 0)
	if err != nil {
		t.Fatalf("list combined: %v", err)
	}
	if total != 1 || len(combined) != 1 {
		t.Errorf("expected exactly 1 loan matching both filters, got total=%d len=%d", total, len(combined))
	}
}

func TestLoanRepository_List_FilterByStatus(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author := seedAuthor(t, store, "Author")
	book := &models.Book{Title: "Book", AuthorID: author.ID, TotalCopies: 3}
	if err := store.Books.Create(ctx, book); err != nil {
		t.Fatalf("create book: %v", err)
	}
	borrower := seedBorrower(t, store, "borrower@example.com")

	now := time.Now().UTC()
	active := &models.Loan{BookID: book.ID, BorrowerID: borrower.ID, BorrowedAt: now, DueAt: now.Add(24 * time.Hour)}
	overdue := &models.Loan{BookID: book.ID, BorrowerID: borrower.ID, BorrowedAt: now.Add(-48 * time.Hour), DueAt: now.Add(-24 * time.Hour)}
	returnedAt := now
	returned := &models.Loan{BookID: book.ID, BorrowerID: borrower.ID, BorrowedAt: now.Add(-72 * time.Hour), DueAt: now.Add(-48 * time.Hour), ReturnedAt: &returnedAt}

	for _, l := range []*models.Loan{active, overdue, returned} {
		if err := store.Loans.Create(ctx, l); err != nil {
			t.Fatalf("create loan: %v", err)
		}
	}
	// returned's ReturnedAt has to be set via MarkReturned since Create
	// doesn't accept it directly.
	if err := store.Loans.MarkReturned(ctx, returned.ID, returnedAt); err != nil {
		t.Fatalf("mark returned: %v", err)
	}

	cases := []struct {
		status models.LoanStatus
		wantID int64
	}{
		{models.LoanStatusActive, active.ID},
		{models.LoanStatusOverdue, overdue.ID},
		{models.LoanStatusReturned, returned.ID},
	}
	for _, tc := range cases {
		results, total, err := store.Loans.List(ctx, LoanFilter{Status: tc.status}, 10, 0)
		if err != nil {
			t.Fatalf("list status=%s: %v", tc.status, err)
		}
		if total != 1 || len(results) != 1 || results[0].ID != tc.wantID {
			t.Errorf("status=%s: expected exactly loan %d, got total=%d results=%+v", tc.status, tc.wantID, total, results)
		}
	}

	all, total, err := store.Loans.List(ctx, LoanFilter{}, 10, 0)
	if err != nil {
		t.Fatalf("list all: %v", err)
	}
	if total != 3 || len(all) != 3 {
		t.Errorf("expected all 3 loans with no status filter, got total=%d len=%d", total, len(all))
	}
}

func TestLoanRepository_MarkReturned_NotFound(t *testing.T) {
	store := newTestDB(t)
	if err := store.Loans.MarkReturned(context.Background(), 9999, time.Now()); err != ErrNotFound {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

func TestLoanRepository_CountUnreturnedAndOverdue(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author := seedAuthor(t, store, "Author")
	book := &models.Book{Title: "Book", AuthorID: author.ID, TotalCopies: 4}
	if err := store.Books.Create(ctx, book); err != nil {
		t.Fatalf("create book: %v", err)
	}
	borrower := seedBorrower(t, store, "borrower@example.com")
	other := seedBorrower(t, store, "other@example.com")

	now := time.Now().UTC()
	overdue := &models.Loan{BookID: book.ID, BorrowerID: borrower.ID, BorrowedAt: now.Add(-48 * time.Hour), DueAt: now.Add(-24 * time.Hour)}
	active := &models.Loan{BookID: book.ID, BorrowerID: borrower.ID, BorrowedAt: now, DueAt: now.Add(24 * time.Hour)}
	foreign := &models.Loan{BookID: book.ID, BorrowerID: other.ID, BorrowedAt: now, DueAt: now.Add(24 * time.Hour)}
	for _, l := range []*models.Loan{overdue, active, foreign} {
		if err := store.Loans.Create(ctx, l); err != nil {
			t.Fatalf("create loan: %v", err)
		}
	}

	n, err := store.Loans.CountUnreturned(ctx, borrower.ID)
	if err != nil {
		t.Fatalf("count unreturned: %v", err)
	}
	if n != 2 {
		t.Errorf("expected 2 unreturned loans for the borrower, got %d", n)
	}

	overdueN, err := store.Loans.CountOverdue(ctx, borrower.ID, now)
	if err != nil {
		t.Fatalf("count overdue: %v", err)
	}
	if overdueN != 1 {
		t.Errorf("expected 1 overdue loan for the borrower, got %d", overdueN)
	}

	// Returning the overdue loan decrements both counts.
	if err := store.Loans.MarkReturned(ctx, overdue.ID, now); err != nil {
		t.Fatalf("mark returned: %v", err)
	}
	if n, _ := store.Loans.CountUnreturned(ctx, borrower.ID); n != 1 {
		t.Errorf("expected 1 unreturned loan after return, got %d", n)
	}
	if n, _ := store.Loans.CountOverdue(ctx, borrower.ID, now); n != 0 {
		t.Errorf("expected no overdue loans after return, got %d", n)
	}
}

func TestLoanRepository_MarkReminded(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author := seedAuthor(t, store, "Author")
	book := &models.Book{Title: "Book", AuthorID: author.ID, TotalCopies: 3}
	if err := store.Books.Create(ctx, book); err != nil {
		t.Fatalf("create book: %v", err)
	}
	borrower := seedBorrower(t, store, "borrower@example.com")

	now := time.Now().UTC()
	overdue := &models.Loan{BookID: book.ID, BorrowerID: borrower.ID, BorrowedAt: now.Add(-48 * time.Hour), DueAt: now.Add(-24 * time.Hour)}
	active := &models.Loan{BookID: book.ID, BorrowerID: borrower.ID, BorrowedAt: now, DueAt: now.Add(24 * time.Hour)}
	for _, l := range []*models.Loan{overdue, active} {
		if err := store.Loans.Create(ctx, l); err != nil {
			t.Fatalf("create loan: %v", err)
		}
	}

	changed, err := store.Loans.MarkReminded(ctx, overdue.ID, now, now)
	if err != nil {
		t.Fatalf("mark reminded: %v", err)
	}
	if !changed {
		t.Fatal("expected the overdue loan to be marked reminded")
	}

	got, err := store.Loans.GetByID(ctx, overdue.ID)
	if err != nil {
		t.Fatalf("get loan: %v", err)
	}
	if got.RemindedAt == nil {
		t.Fatal("expected remindedAt to be persisted")
	}
	if got.ReturnedAt != nil {
		t.Error("marking reminded must not set returnedAt")
	}

	// A second reminder is a no-op: it must not rewrite the timestamp.
	later := now.Add(time.Minute)
	changed, err = store.Loans.MarkReminded(ctx, overdue.ID, later, later)
	if err != nil {
		t.Fatalf("repeat mark reminded: %v", err)
	}
	if changed {
		t.Error("expected the repeat reminder to leave the row unchanged")
	}
	got, _ = store.Loans.GetByID(ctx, overdue.ID)
	if !got.RemindedAt.Equal(now) {
		t.Errorf("repeat reminder rewrote remindedAt to %v, expected it unchanged at %v", *got.RemindedAt, now)
	}

	// A not-yet-overdue loan is never touched.
	changed, err = store.Loans.MarkReminded(ctx, active.ID, now, now)
	if err != nil {
		t.Fatalf("mark active reminded: %v", err)
	}
	if changed {
		t.Error("expected a not-yet-overdue loan not to be marked reminded")
	}
}
