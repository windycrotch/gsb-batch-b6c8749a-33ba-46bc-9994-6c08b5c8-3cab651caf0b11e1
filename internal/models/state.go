package models

import "net"

type ClientState struct {
	Authenticated     bool
	SelectedFolder    string
	SelectedMailboxID int64 // Database ID of selected mailbox
	// SelectedReadOnly records the access mode of the current selection.
	// SELECT opens the mailbox read-write (false); EXAMINE opens it
	// read-only (true). Mutating commands (STORE, EXPUNGE and the
	// expunge phase of CLOSE) must honor this flag so that an EXAMINE
	// session can never change flags or remove messages.
	SelectedReadOnly bool
	Conn             net.Conn
	Username         string // Local part of the email address (before @)
	Email            string // Full email address from IDP (username@domain)
	UserID           int64  // Deprecated: kept for backward-compatible tests
	DomainID         int64  // Deprecated: kept for backward-compatible tests
	// Mailbox state tracking for NOOP and other commands
	LastMessageCount int   // Last known message count in selected folder
	LastRecentCount  int   // Last known recent (unseen) message count
	UIDValidity      int64 // UID validity for selected mailbox
	UIDNext          int64 // Next UID for selected mailbox
}

// SelectionActive reports whether a mailbox is currently selected.
func (s *ClientState) SelectionActive() bool {
	return s != nil && s.SelectedMailboxID != 0
}

// CanMutateSelection reports whether the selected mailbox may be modified.
// It is false for an EXAMINE (read-only) selection.
func (s *ClientState) CanMutateSelection() bool {
	return s != nil && s.SelectedMailboxID != 0 && !s.SelectedReadOnly
}
