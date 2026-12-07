package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"Library-Management-Backend/internal/models"
)

type LoanRepository struct{ db Querier }

func NewLoanRepository(db Querier) *LoanRepository { return &LoanRepository{db: db} }

const loanSelectJoined = `
	SELECT l.id, l.book_id, b.title, l.borrower_id, br.name, l.borrowed_at, l.due_at, l.returned_at, l.reminded_at, l.created_at
	FROM loans l
	JOIN books b ON b.id = l.book_id
	JOIN borrowers br ON br.id = l.borrower_id`

func scanLoan(row interface{ Scan(...any) error }) (models.Loan, error) {
	var l models.Loan
	err := row.Scan(&l.ID, &l.BookID, &l.BookTitle, &l.BorrowerID, &l.BorrowerName,
		&l.BorrowedAt, &l.DueAt, &l.ReturnedAt, &l.RemindedAt, &l.CreatedAt)
	return l, err
}

// Create inserts a new loan row. It does not touch books.available_copies
// — callers (the service layer) are expected to call
// BookRepository.DecrementAvailable in the same Store.WithinTx.
func (r *LoanRepository) Create(ctx context.Context, l *models.Loan) error {
	now := time.Now().UTC()
	res, err := r.db.ExecContext(ctx,
		`INSERT INTO loans (book_id, borrower_id, borrowed_at, due_at, created_at) VALUES (?, ?, ?, ?, ?)`,
		l.BookID, l.BorrowerID, l.BorrowedAt, l.DueAt, now,
	)
	if err != nil {
		if IsForeignKeyViolation(err) {
			return fmt.Errorf("book or borrower: %w", ErrNotFound)
		}
		return fmt.Errorf("insert loan: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return fmt.Errorf("read inserted loan id: %w", err)
	}
	l.ID, l.CreatedAt = id, now
	return nil
}

func (r *LoanRepository) GetByID(ctx context.Context, id int64) (*models.Loan, error) {
	l, err := scanLoan(r.db.QueryRowContext(ctx, loanSelectJoined+` WHERE l.id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get loan %d: %w", id, err)
	}
	return &l, nil
}

// LoanFilter narrows List results. Zero values mean "no filter" for that field.
type LoanFilter struct {
	BookID     int64
	BorrowerID int64
	Status     models.LoanStatus // "" means any status
}

func (r *LoanRepository) List(ctx context.Context, filter LoanFilter, limit, offset int) ([]models.Loan, int, error) {
	where := []string{"1 = 1"}
	args := []any{}

	if filter.BookID != 0 {
		where = append(where, "l.book_id = ?")
		args = append(args, filter.BookID)
	}
	if filter.BorrowerID != 0 {
		where = append(where, "l.borrower_id = ?")
		args = append(args, filter.BorrowerID)
	}
	switch filter.Status {
	case models.LoanStatusActive:
		where = append(where, "l.returned_at IS NULL AND l.due_at >= ?")
		args = append(args, time.Now().UTC())
	case models.LoanStatusOverdue:
		where = append(where, "l.returned_at IS NULL AND l.due_at < ?")
		args = append(args, time.Now().UTC())
	case models.LoanStatusReturned:
		where = append(where, "l.returned_at IS NOT NULL")
	}
	whereClause := strings.Join(where, " AND ")

	var total int
	countQuery := `SELECT COUNT(*) FROM loans l WHERE ` + whereClause
	if err := r.db.QueryRowContext(ctx, countQuery, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count loans: %w", err)
	}

	query := loanSelectJoined + ` WHERE ` + whereClause + ` ORDER BY l.id DESC LIMIT ? OFFSET ?`
	rows, err := r.db.QueryContext(ctx, query, append(args, limit, offset)...)
	if err != nil {
		return nil, 0, fmt.Errorf("list loans: %w", err)
	}
	defer func() { _ = rows.Close() }()

	loans := make([]models.Loan, 0, limit)
	for rows.Next() {
		l, err := scanLoan(rows)
		if err != nil {
			return nil, 0, fmt.Errorf("scan loan: %w", err)
		}
		loans = append(loans, l)
	}
	return loans, total, rows.Err()
}

// MarkReturned sets returned_at, but only for a loan that isn't already
// returned — the WHERE clause makes this idempotent under a race (two
// concurrent "return this loan" requests): only the first affects a row,
// the second gets ErrAlreadyReturned instead of silently overwriting the
// original return timestamp.
func (r *LoanRepository) MarkReturned(ctx context.Context, loanID int64, returnedAt time.Time) error {
	res, err := r.db.ExecContext(ctx,
		`UPDATE loans SET returned_at = ? WHERE id = ? AND returned_at IS NULL`,
		returnedAt, loanID,
	)
	if err != nil {
		return fmt.Errorf("mark loan %d returned: %w", loanID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected: %w", err)
	}
	if n == 0 {
		// Distinguish "loan doesn't exist" from "loan exists but is
		// already returned" — the caller (service layer) maps these to
		// different, more useful error messages.
		if _, getErr := r.GetByID(ctx, loanID); errors.Is(getErr, ErrNotFound) {
			return ErrNotFound
		}
		return ErrAlreadyReturned
	}
	return nil
}

var ErrAlreadyReturned = errors.New("loan has already been returned")

// CountUnreturned returns how many loans the borrower currently has
// outstanding (returned_at IS NULL), regardless of whether they are
// overdue. The borrow service calls this inside the same transaction as
// the copy decrement so the quota decision can't race another borrow.
func (r *LoanRepository) CountUnreturned(ctx context.Context, borrowerID int64) (int, error) {
	var n int
	if err := r.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM loans WHERE borrower_id = ? AND returned_at IS NULL`,
		borrowerID,
	).Scan(&n); err != nil {
		return 0, fmt.Errorf("count outstanding loans for borrower %d: %w", borrowerID, err)
	}
	return n, nil
}

// CountOverdue returns how many of the borrower's unreturned loans are
// past due. Non-zero means the borrower has an overdue item outstanding
// and is blocked from borrowing until it is returned.
func (r *LoanRepository) CountOverdue(ctx context.Context, borrowerID int64, now time.Time) (int, error) {
	var n int
	if err := r.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM loans WHERE borrower_id = ? AND returned_at IS NULL AND due_at < ?`,
		borrowerID, now,
	).Scan(&n); err != nil {
		return 0, fmt.Errorf("count overdue loans for borrower %d: %w", borrowerID, err)
	}
	return n, nil
}

// MarkReminded records that a reminder was sent for an overdue,
// unreturned loan. The WHERE clause encodes every precondition in one
// statement: a returned loan, a not-yet-overdue loan, or a loan already
// reminded all leave the row untouched (0 rows affected), so an idempotent
// repeat reminder never rewrites reminded_at, and it can never touch
// returned_at. Callers inspect the loan afterwards to decide whether the
// no-op was benign (already reminded) or a conflict.
func (r *LoanRepository) MarkReminded(ctx context.Context, loanID int64, now, remindedAt time.Time) (bool, error) {
	res, err := r.db.ExecContext(ctx,
		`UPDATE loans SET reminded_at = ?
		 WHERE id = ? AND returned_at IS NULL AND due_at < ? AND reminded_at IS NULL`,
		remindedAt, loanID, now,
	)
	if err != nil {
		return false, fmt.Errorf("mark loan %d reminded: %w", loanID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read rows affected: %w", err)
	}
	return n > 0, nil
}
