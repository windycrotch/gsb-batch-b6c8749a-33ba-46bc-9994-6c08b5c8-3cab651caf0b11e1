// Copyright 2026 The Casdoor Authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package casdoorsdk

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
)

// User import sessions split the one-shot UploadUsers() import into a
// prechecked, batched and resumable pipeline:
//
//  1. NewUserImportSession() parses the Excel file and validates every row
//     against the User fields, without creating any user.
//  2. SubmitNextBatch()/SubmitAll() import the valid rows in fixed-size
//     batches through the "/api/upload-users" API, remembering the rows that
//     were successfully submitted.
//  3. When a batch fails, the session stays resumable: retrying submits only
//     the failed batch, the rows that already succeeded are never sent again.
//  4. Progress() reports the total, the succeeded and the failed rows.
//  5. Cleanup() discards a finished session; the users it created are kept.

// The states of a UserImportSession.
const (
	// ImportSessionPending means the session still has rows to submit.
	ImportSessionPending = "pending"
	// ImportSessionFailed means the last batch failed. The session is
	// resumable: submitting again retries the failed batch only.
	ImportSessionFailed = "failed"
	// ImportSessionCompleted means every importable row was submitted
	// successfully. Submitting a completed session does not create any user.
	ImportSessionCompleted = "completed"
)

var (
	// ErrImportSessionNotFound is returned when querying or submitting a
	// session that does not exist, e.g. after it was cleaned up.
	ErrImportSessionNotFound = errors.New("the user import session does not exist")
	// ErrImportSessionBusy is returned when a submission is already running
	// for the session: concurrent submissions of one session are serialized,
	// and the later request is rejected instead of submitting the same rows
	// a second time.
	ErrImportSessionBusy = errors.New("the user import session is already being submitted")
	// ErrImportSessionCompleted is returned when submitting a session whose
	// rows were all imported already. No user is created by such a call.
	ErrImportSessionCompleted = errors.New("the user import session is already completed")
	// ErrImportSessionActive is returned when cleaning up a session that is
	// neither completed nor failed yet.
	ErrImportSessionActive = errors.New("the user import session is still active")
)

// DefaultImportBatchSize is the number of rows submitted per batch when
// WithImportBatchSize() is not used.
const DefaultImportBatchSize = 100

// ImportRowError describes why one row of the imported file was rejected,
// either by the precheck or by the submission of its batch. Row is the
// 1-based row number as it appears in Excel (the header is row 1).
type ImportRowError struct {
	Row    int    `json:"row"`
	Column string `json:"column,omitempty"`
	Reason string `json:"reason"`
}

// ImportPrecheckResult is the outcome of validating the imported file against
// the User fields. No user is created by the precheck.
type ImportPrecheckResult struct {
	// TotalRows is the number of data rows in the file, excluding the header
	// and the blank rows.
	TotalRows int `json:"totalRows"`
	// ImportableRows is the number of data rows that passed the validation
	// and will be imported by the session.
	ImportableRows int `json:"importableRows"`
	// RowErrors lists, per row, why the row cannot be imported.
	RowErrors []ImportRowError `json:"rowErrors,omitempty"`
}

// ImportBatchResult describes one submitted batch.
type ImportBatchResult struct {
	// BatchIndex is the 0-based index of the batch inside the session.
	BatchIndex int `json:"batchIndex"`
	// Rows are the Excel row numbers submitted in this batch.
	Rows []int `json:"rows"`
	// Succeeded is false when the batch was rejected by Casdoor; the session
	// is then in the ImportSessionFailed state and the batch can be retried.
	Succeeded bool `json:"succeeded"`
}

// ImportProgress is a snapshot of a session, as returned by Progress().
type ImportProgress struct {
	Id             string `json:"id"`
	State          string `json:"state"`
	TotalRows      int    `json:"totalRows"`
	ImportableRows int    `json:"importableRows"`
	SucceededRows  int    `json:"succeededRows"`
	PendingRows    int    `json:"pendingRows"`
	// FailedRows lists the rows rejected by the precheck and, while the
	// session is in the failed state, the rows of the failed batch.
	FailedRows []ImportRowError `json:"failedRows,omitempty"`
	// SucceededRowNumbers are the Excel row numbers already imported. They
	// are never submitted again, even if the session is retried.
	SucceededRowNumbers []int `json:"succeededRowNumbers,omitempty"`
}

// UserImportSession is a prechecked, batched and resumable import of users
// from an Excel file. Create one with NewUserImportSession().
type UserImportSession struct {
	id        string
	client    *Client
	batchSize int

	header []string
	// rows are the rows that passed the precheck, in file order.
	rows []xlsxRow
	// precheckErrors are the errors of the rows that failed the precheck.
	precheckErrors []ImportRowError
	totalRows      int

	// mu serializes the submissions of the session, so that two concurrent
	// requests can never submit the same row twice.
	mu sync.Mutex
	// next is the index in rows of the first row not submitted yet.
	next int
	// succeededRows are the Excel row numbers submitted successfully.
	succeededRows []int
	// batchErrors are the errors of the last failed batch, cleared on retry.
	batchErrors []ImportRowError
	state       string
	cleaned     bool
}

// UserImportSessionOption customizes a UserImportSession.
type UserImportSessionOption func(*UserImportSession)

// WithImportBatchSize sets how many rows are submitted per batch.
func WithImportBatchSize(size int) UserImportSessionOption {
	return func(s *UserImportSession) {
		if size > 0 {
			s.batchSize = size
		}
	}
}

var importSessions = struct {
	sync.Mutex
	byId map[string]*UserImportSession
}{byId: map[string]*UserImportSession{}}

// NewUserImportSession creates an import session for an Excel (.xlsx) file
// like the one of UploadUsers(): the first row of the first sheet is the
// header, each column is named after a field of User.
//
// The file is parsed and every row is validated against the User fields:
// "Name" is required, an empty "Owner" means the client's organization, a
// boolean column only accepts "1" and "0", and a list column must be a JSON
// array. The returned ImportPrecheckResult reports the row number and the
// reason of every invalid row, and how many rows can be imported. The
// precheck does not create any user; the valid rows are imported later, in
// batches, by SubmitNextBatch()/SubmitAll().
func (c *Client) NewUserImportSession(fileBytes []byte, opts ...UserImportSessionOption) (*UserImportSession, *ImportPrecheckResult, error) {
	xlsxRows, err := readXlsx(fileBytes)
	if err != nil {
		return nil, nil, err
	}
	if len(xlsxRows) == 0 {
		return nil, nil, errors.New("the .xlsx file is empty: its first row must be the header")
	}

	s := &UserImportSession{
		id:        newImportSessionId(),
		client:    c,
		batchSize: DefaultImportBatchSize,
		header:    xlsxRows[0].Cells,
		state:     ImportSessionPending,
	}
	for _, opt := range opts {
		opt(s)
	}

	result := s.precheck(xlsxRows[1:])

	importSessions.Lock()
	importSessions.byId[s.id] = s
	importSessions.Unlock()

	return s, result, nil
}

func newImportSessionId() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return "import-" + hex.EncodeToString(b)
}

// GetUserImportSession returns the import session with the given ID, or
// ErrImportSessionNotFound if it does not exist, e.g. after its Cleanup().
func (c *Client) GetUserImportSession(id string) (*UserImportSession, error) {
	importSessions.Lock()
	defer importSessions.Unlock()

	s, ok := importSessions.byId[id]
	if !ok {
		return nil, ErrImportSessionNotFound
	}
	return s, nil
}

// Id returns the ID of the session, to be used with GetUserImportSession().
func (s *UserImportSession) Id() string {
	return s.id
}

// precheck validates every data row against the User fields and keeps the
// valid ones for the batched submission.
func (s *UserImportSession) precheck(dataRows []xlsxRow) *ImportPrecheckResult {
	columns := map[int]userColumn{}
	for i, name := range s.header {
		if name == "" {
			continue
		}
		column, ok := userColumns[strings.ToLower(name)]
		if !ok {
			s.precheckErrors = append(s.precheckErrors, ImportRowError{
				Row:    1,
				Column: name,
				Reason: "unknown column: it does not match any field of User",
			})
			continue
		}
		column.name = name
		columns[i] = column
	}

	nameIndex := -1
	ownerIndex := -1
	for i, column := range columns {
		switch column.field {
		case "name":
			nameIndex = i
		case "owner":
			ownerIndex = i
		}
	}

	for _, row := range dataRows {
		if isBlankRow(row.Cells) {
			continue
		}
		s.totalRows++

		var rowErrors []ImportRowError
		for i, column := range columns {
			value := cellValue(row.Cells, i)
			if reason := column.validate(value); reason != "" {
				rowErrors = append(rowErrors, ImportRowError{Row: row.Number, Column: column.name, Reason: reason})
			}
		}
		if nameIndex == -1 || cellValue(row.Cells, nameIndex) == "" {
			rowErrors = append(rowErrors, ImportRowError{Row: row.Number, Column: "Name", Reason: "the name is required"})
		}

		if len(rowErrors) > 0 {
			s.precheckErrors = append(s.precheckErrors, rowErrors...)
			continue
		}

		// an empty Owner means the client's organization
		if ownerIndex != -1 && cellValue(row.Cells, ownerIndex) == "" {
			setCell(&row.Cells, ownerIndex, s.client.OrganizationName)
		}
		s.rows = append(s.rows, row)
	}

	return &ImportPrecheckResult{
		TotalRows:      s.totalRows,
		ImportableRows: len(s.rows),
		RowErrors:      s.precheckErrors,
	}
}

func isBlankRow(cells []string) bool {
	for _, cell := range cells {
		if cell != "" {
			return false
		}
	}
	return true
}

func cellValue(cells []string, index int) string {
	if index < 0 || index >= len(cells) {
		return ""
	}
	return cells[index]
}

func setCell(cells *[]string, index int, value string) {
	for len(*cells) <= index {
		*cells = append(*cells, "")
	}
	(*cells)[index] = value
}

// SubmitNextBatch submits the next batch of pending rows to Casdoor. Only the
// rows that passed the precheck and were not submitted successfully yet are
// sent, so retrying after a failure never creates a user twice.
//
// When the batch fails, the session goes to the ImportSessionFailed state and
// the next SubmitNextBatch() call retries the same batch. When every row is
// imported, the session goes to the ImportSessionCompleted state and further
// calls return ErrImportSessionCompleted without contacting Casdoor.
//
// Concurrent submissions of the same session are serialized: a call made
// while another submission is running fails with ErrImportSessionBusy.
func (s *UserImportSession) SubmitNextBatch() (*ImportBatchResult, error) {
	if !s.mu.TryLock() {
		return nil, ErrImportSessionBusy
	}
	defer s.mu.Unlock()

	result, _, err := s.submitNextBatchLocked()
	return result, err
}

// SubmitAll submits the remaining batches one after another, until every
// importable row is imported. It stops at the first failed batch, leaving the
// session in the ImportSessionFailed state so that it can be resumed with
// SubmitAll() or SubmitNextBatch(). Calling SubmitAll() on a completed
// session is a no-op and does not create any user.
func (s *UserImportSession) SubmitAll() error {
	if !s.mu.TryLock() {
		return ErrImportSessionBusy
	}
	defer s.mu.Unlock()

	for {
		_, done, err := s.submitNextBatchLocked()
		if err != nil {
			if err == ErrImportSessionCompleted {
				return nil
			}
			return err
		}
		if done {
			return nil
		}
	}
}

// submitNextBatchLocked submits the next pending batch. It returns done=true
// when there is nothing left to submit. The caller must hold s.mu.
func (s *UserImportSession) submitNextBatchLocked() (*ImportBatchResult, bool, error) {
	if s.cleaned {
		return nil, false, ErrImportSessionNotFound
	}
	if s.state == ImportSessionCompleted {
		return nil, true, ErrImportSessionCompleted
	}
	if s.next >= len(s.rows) {
		s.state = ImportSessionCompleted
		return nil, true, nil
	}

	end := s.next + s.batchSize
	if end > len(s.rows) {
		end = len(s.rows)
	}
	batch := s.rows[s.next:end]

	result := &ImportBatchResult{BatchIndex: s.next / s.batchSize}
	fileRows := make([][]string, 0, len(batch)+1)
	fileRows = append(fileRows, s.header)
	for _, row := range batch {
		result.Rows = append(result.Rows, row.Number)
		cells := make([]string, len(s.header))
		copy(cells, row.Cells)
		fileRows = append(fileRows, cells)
	}

	fileBytes, err := buildXlsx(fileRows)
	if err != nil {
		return nil, false, err
	}

	if _, err = s.client.UploadUsers(fileBytes); err != nil {
		s.batchErrors = nil
		for _, row := range batch {
			s.batchErrors = append(s.batchErrors, ImportRowError{Row: row.Number, Reason: err.Error()})
		}
		s.state = ImportSessionFailed
		return result, false, err
	}

	s.succeededRows = append(s.succeededRows, result.Rows...)
	s.batchErrors = nil
	s.next = end
	result.Succeeded = true
	if s.next >= len(s.rows) {
		s.state = ImportSessionCompleted
		return result, true, nil
	}
	s.state = ImportSessionPending
	return result, false, nil
}

// Progress returns a snapshot of the session: its state, the total, succeeded
// and pending row counts, and the failed rows with their reasons. It returns
// ErrImportSessionNotFound after the session was cleaned up.
func (s *UserImportSession) Progress() (*ImportProgress, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.cleaned {
		return nil, ErrImportSessionNotFound
	}

	failed := make([]ImportRowError, 0, len(s.precheckErrors)+len(s.batchErrors))
	failed = append(failed, s.precheckErrors...)
	failed = append(failed, s.batchErrors...)

	return &ImportProgress{
		Id:                  s.id,
		State:               s.state,
		TotalRows:           s.totalRows,
		ImportableRows:      len(s.rows),
		SucceededRows:       len(s.succeededRows),
		PendingRows:         len(s.rows) - s.next,
		FailedRows:          failed,
		SucceededRowNumbers: append([]int(nil), s.succeededRows...),
	}, nil
}

// Cleanup discards a completed or failed session: the session is forgotten
// and GetUserImportSession()/Progress() report it as not existing anymore.
// The users that the session created are not affected. A session that still
// has rows to submit cannot be cleaned up (ErrImportSessionActive).
func (s *UserImportSession) Cleanup() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.cleaned {
		return ErrImportSessionNotFound
	}
	if s.state != ImportSessionCompleted && s.state != ImportSessionFailed {
		return ErrImportSessionActive
	}

	s.cleaned = true
	importSessions.Lock()
	delete(importSessions.byId, s.id)
	importSessions.Unlock()
	return nil
}

// userColumnKind is how a column of the imported file maps to a User field.
type userColumnKind int

const (
	userColumnString userColumnKind = iota
	userColumnBool
	userColumnNumber
	userColumnList
	userColumnObject
)

// userColumn is one column of the imported file, mapped to a User field.
type userColumn struct {
	name  string // the column name in the file
	field string // the lowercase JSON name of the User field
	kind  userColumnKind
}

// validate checks one cell against the field rules. An empty cell is always
// valid: it leaves the field at its zero value.
func (c userColumn) validate(value string) string {
	if value == "" {
		return ""
	}

	switch c.kind {
	case userColumnBool:
		if value != "1" && value != "0" {
			return fmt.Sprintf("a boolean column only accepts \"1\" and \"0\", got %q", value)
		}
	case userColumnNumber:
		if _, err := strconv.ParseFloat(value, 64); err != nil {
			return fmt.Sprintf("a number column only accepts a number, got %q", value)
		}
	case userColumnList:
		var list []json.RawMessage
		if err := json.Unmarshal([]byte(value), &list); err != nil {
			return fmt.Sprintf("a list column only accepts a JSON array, got %q", value)
		}
	case userColumnObject:
		var object map[string]json.RawMessage
		if err := json.Unmarshal([]byte(value), &object); err != nil {
			return fmt.Sprintf("an object column only accepts a JSON object, got %q", value)
		}
	}
	return ""
}

// userColumns maps the lowercase names of the User fields (both the Go field
// names, as used in the header of the imported file, and their JSON names) to
// their column kind.
var userColumns = buildUserColumns()

func buildUserColumns() map[string]userColumn {
	columns := map[string]userColumn{}
	t := reflect.TypeOf(User{})
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)

		kind := userColumnString
		switch f.Type.Kind() {
		case reflect.Bool:
			kind = userColumnBool
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
			reflect.Float32, reflect.Float64:
			kind = userColumnNumber
		case reflect.Slice, reflect.Array:
			kind = userColumnList
		case reflect.Map, reflect.Struct:
			kind = userColumnObject
		}

		column := userColumn{kind: kind}
		jsonName := strings.Split(f.Tag.Get("json"), ",")[0]
		if jsonName == "" || jsonName == "-" {
			jsonName = f.Name
		}
		column.field = strings.ToLower(jsonName)

		columns[strings.ToLower(f.Name)] = column
		columns[column.field] = column
	}
	return columns
}
