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
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// uploadUsersStub is a local fake of the Casdoor "/api/upload-users" API. It
// records every uploaded batch and the users it "created", and can be told to
// fail or to block, to exercise the retry and the concurrency behaviors.
type uploadUsersStub struct {
	mu        sync.Mutex
	calls     [][]xlsxRow // the data rows of every received upload, header excluded
	users     []string    // the "owner/name" of every created user
	failures  int         // the number of upcoming calls that must fail
	entered   chan struct{}
	release   chan struct{}
	inFlight  int
	maxFlight int
}

func newUploadUsersStub(t *testing.T) (*uploadUsersStub, *Client) {
	t.Helper()

	stub := &uploadUsersStub{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/upload-users" {
			t.Errorf("Unexpected path: %s", r.URL.Path)
		}

		stub.mu.Lock()
		stub.inFlight++
		if stub.inFlight > stub.maxFlight {
			stub.maxFlight = stub.inFlight
		}
		entered := stub.entered
		release := stub.release
		stub.mu.Unlock()

		if entered != nil {
			entered <- struct{}{}
		}
		if release != nil {
			<-release
		}

		defer func() {
			stub.mu.Lock()
			stub.inFlight--
			stub.mu.Unlock()
		}()

		_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil {
			t.Errorf("Failed to parse the content type: %v", err)
			return
		}
		part, err := multipart.NewReader(r.Body, params["boundary"]).NextPart()
		if err != nil {
			t.Errorf("Failed to read the multipart body: %v", err)
			return
		}
		fileBytes, err := io.ReadAll(part)
		if err != nil {
			t.Errorf("Failed to read the file: %v", err)
			return
		}

		rows, err := readXlsx(fileBytes)
		if err != nil {
			t.Errorf("The uploaded file is not a valid xlsx file: %v", err)
			return
		}

		stub.mu.Lock()
		defer stub.mu.Unlock()

		stub.calls = append(stub.calls, rows[1:])
		if stub.failures > 0 {
			stub.failures--
			_, _ = w.Write([]byte(`{"status":"error","msg":"stub: the import failed"}`))
			return
		}

		ownerIndex, nameIndex := 0, 1
		for i, column := range rows[0].Cells {
			switch column {
			case "Owner":
				ownerIndex = i
			case "Name":
				nameIndex = i
			}
		}
		for _, row := range rows[1:] {
			stub.users = append(stub.users, cellValue(row.Cells, ownerIndex)+"/"+cellValue(row.Cells, nameIndex))
		}

		_, _ = w.Write([]byte(`{"status":"ok","msg":""}`))
	}))
	t.Cleanup(server.Close)

	return stub, NewClient(server.URL, "clientId", "clientSecret", "", "myorg", "app")
}

func (s *uploadUsersStub) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *uploadUsersStub) callNames(call int) []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	var names []string
	for _, row := range s.calls[call] {
		names = append(names, cellValue(row.Cells, 1))
	}
	return names
}

func (s *uploadUsersStub) createdUsers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.users...)
}

// userImportFile builds the xlsx file imported by the tests: a header and one
// row per name, all valid.
func userImportFile(t *testing.T, names ...string) []byte {
	t.Helper()

	rows := [][]string{{"Owner", "Name", "DisplayName", "IsAdmin", "Groups"}}
	for _, name := range names {
		rows = append(rows, []string{"", name, "Display " + name, "1", `["g1"]`})
	}
	return newTestXlsx(t, rows)
}

// TestUserImportPrecheck checks that the precheck validates every row against
// the User fields, reports the row numbers and reasons, and creates nothing.
func TestUserImportPrecheck(t *testing.T) {
	stub, c := newUploadUsersStub(t)

	file := newTestXlsx(t, [][]string{
		{"Owner", "Name", "DisplayName", "IsAdmin", "Groups", "Score", "UnknownColumn"},
		{"", "alice", "Alice", "1", `["g1"]`, "10", "x"},        // valid, the owner defaults to the client's organization
		{"", "", "No name", "1", "", "", ""},                    // row 3: the name is required
		{"", "bob", "Bob", "yes", "", "", ""},                   // row 4: a boolean column only accepts 1/0
		{"", "carol", "Carol", "0", "not-a-json-array", "", ""}, // row 5: a list column must be a JSON array
		{"", "", "", "", "", "", ""},                            // blank rows are skipped
	})

	session, result, err := c.NewUserImportSession(file)
	if err != nil {
		t.Fatalf("Failed to create the import session: %v", err)
	}

	if result.TotalRows != 4 || result.ImportableRows != 1 {
		t.Fatalf("Unexpected precheck counts: total %d != 4, importable %d != 1", result.TotalRows, result.ImportableRows)
	}

	wantErrors := map[int]string{
		1: "UnknownColumn", // the header column matches no User field
		3: "Name",
		4: "IsAdmin",
		5: "Groups",
	}
	gotErrors := map[int]string{}
	for _, rowError := range result.RowErrors {
		if _, ok := gotErrors[rowError.Row]; ok {
			t.Fatalf("Expected one error per row, got a second one for row %d: %v", rowError.Row, result.RowErrors)
		}
		gotErrors[rowError.Row] = rowError.Column
		if rowError.Reason == "" {
			t.Fatalf("The error of row %d has no reason", rowError.Row)
		}
	}
	for row, column := range wantErrors {
		if gotErrors[row] != column {
			t.Fatalf("Unexpected precheck errors: got %v, want an error on the column %s of row %d", result.RowErrors, column, row)
		}
	}

	// the precheck does not create any user
	if stub.callCount() != 0 || len(stub.createdUsers()) != 0 {
		t.Fatalf("The precheck must not call Casdoor, got %d calls and the users %v", stub.callCount(), stub.createdUsers())
	}

	// only the valid row is imported, with the owner defaulted to the client's organization
	if err = session.SubmitAll(); err != nil {
		t.Fatalf("Failed to submit the session: %v", err)
	}
	if users := stub.createdUsers(); len(users) != 1 || users[0] != "myorg/alice" {
		t.Fatalf("Unexpected created users: %v", users)
	}
}

// TestUserImportBatchRetry checks that a failed batch can be retried without
// resubmitting the rows that already succeeded, and that a completed session
// does not accept new submissions.
func TestUserImportBatchRetry(t *testing.T) {
	stub, c := newUploadUsersStub(t)

	file := userImportFile(t, "u1", "u2", "u3", "u4", "u5")
	session, result, err := c.NewUserImportSession(file, WithImportBatchSize(2))
	if err != nil {
		t.Fatalf("Failed to create the import session: %v", err)
	}
	if result.ImportableRows != 5 {
		t.Fatalf("Expected 5 importable rows, got %d", result.ImportableRows)
	}

	// the first batch succeeds: rows 2 and 3
	batch, err := session.SubmitNextBatch()
	if err != nil || !batch.Succeeded || fmt.Sprint(batch.Rows) != "[2 3]" {
		t.Fatalf("Unexpected first batch: %+v, %v", batch, err)
	}

	// the second batch fails once: the session is resumable, the failed rows are reported
	stub.failures = 1
	batch, err = session.SubmitNextBatch()
	if err == nil || batch.Succeeded {
		t.Fatalf("Expected the second batch to fail, got %+v, %v", batch, err)
	}
	progress, err := session.Progress()
	if err != nil {
		t.Fatalf("Failed to get the progress: %v", err)
	}
	if progress.State != ImportSessionFailed || progress.SucceededRows != 2 || progress.PendingRows != 3 {
		t.Fatalf("Unexpected progress after the failure: %+v", progress)
	}
	if len(progress.FailedRows) != 2 || progress.FailedRows[0].Row != 4 || progress.FailedRows[1].Row != 5 {
		t.Fatalf("Expected the rows 4 and 5 to be reported as failed, got %+v", progress.FailedRows)
	}

	// retrying submits only the failed batch, then the remaining one
	batch, err = session.SubmitNextBatch()
	if err != nil || !batch.Succeeded || fmt.Sprint(batch.Rows) != "[4 5]" {
		t.Fatalf("Unexpected retried batch: %+v, %v", batch, err)
	}
	batch, err = session.SubmitNextBatch()
	if err != nil || !batch.Succeeded || fmt.Sprint(batch.Rows) != "[6]" {
		t.Fatalf("Unexpected last batch: %+v, %v", batch, err)
	}

	progress, err = session.Progress()
	if err != nil {
		t.Fatalf("Failed to get the progress: %v", err)
	}
	if progress.State != ImportSessionCompleted || progress.SucceededRows != 5 || progress.PendingRows != 0 || len(progress.FailedRows) != 0 {
		t.Fatalf("Unexpected final progress: %+v", progress)
	}

	// the rows of the first batch were never resubmitted: u1 and u2 were uploaded exactly once
	if stub.callCount() != 4 {
		t.Fatalf("Expected 4 uploads (2+2+1 rows with one retry), got %d", stub.callCount())
	}
	wantCalls := [][]string{{"u1", "u2"}, {"u3", "u4"}, {"u3", "u4"}, {"u5"}}
	for i, want := range wantCalls {
		if got := stub.callNames(i); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("Unexpected upload %d: got %v, want %v", i, got, want)
		}
	}
	if users := stub.createdUsers(); len(users) != 5 {
		t.Fatalf("Expected 5 created users, got %v", users)
	}

	// a completed session cannot be submitted again: no user is created
	if _, err = session.SubmitNextBatch(); !errors.Is(err, ErrImportSessionCompleted) {
		t.Fatalf("Expected ErrImportSessionCompleted, got %v", err)
	}
	if err = session.SubmitAll(); err != nil {
		t.Fatalf("SubmitAll on a completed session must be a no-op, got %v", err)
	}
	if stub.callCount() != 4 || len(stub.createdUsers()) != 5 {
		t.Fatalf("Resubmitting a completed session must not call Casdoor, got %d calls and %v", stub.callCount(), stub.createdUsers())
	}
}

// TestUserImportConcurrentSubmit checks that concurrent submissions of one
// session are serialized: the later request is rejected and no row is
// submitted twice.
func TestUserImportConcurrentSubmit(t *testing.T) {
	stub, c := newUploadUsersStub(t)
	stub.entered = make(chan struct{})
	stub.release = make(chan struct{})

	file := userImportFile(t, "u1", "u2")
	session, _, err := c.NewUserImportSession(file, WithImportBatchSize(2))
	if err != nil {
		t.Fatalf("Failed to create the import session: %v", err)
	}

	firstDone := make(chan error, 1)
	go func() {
		_, err := session.SubmitNextBatch()
		firstDone <- err
	}()

	// wait until the first submission holds the session and is blocked in Casdoor
	<-stub.entered

	// a concurrent submission of the same session is explicitly rejected
	if _, err = session.SubmitNextBatch(); !errors.Is(err, ErrImportSessionBusy) {
		t.Fatalf("Expected ErrImportSessionBusy, got %v", err)
	}
	if err = session.SubmitAll(); !errors.Is(err, ErrImportSessionBusy) {
		t.Fatalf("Expected ErrImportSessionBusy from SubmitAll, got %v", err)
	}

	close(stub.release)
	if err = <-firstDone; err != nil {
		t.Fatalf("The first submission failed: %v", err)
	}

	stub.mu.Lock()
	maxFlight := stub.maxFlight
	stub.mu.Unlock()
	if maxFlight != 1 {
		t.Fatalf("Expected at most 1 upload in flight, got %d", maxFlight)
	}
	if stub.callCount() != 1 || len(stub.createdUsers()) != 2 {
		t.Fatalf("Expected exactly one upload of the 2 users, got %d calls and %v", stub.callCount(), stub.createdUsers())
	}

	progress, err := session.Progress()
	if err != nil || progress.State != ImportSessionCompleted {
		t.Fatalf("Expected the session to be completed, got %+v, %v", progress, err)
	}
}

// TestUserImportCleanup checks that a finished session can be cleaned up,
// that it is reported as not existing afterwards, and that the cleanup does
// not affect the users it created.
func TestUserImportCleanup(t *testing.T) {
	stub, c := newUploadUsersStub(t)

	// an active session cannot be cleaned up
	active, _, err := c.NewUserImportSession(userImportFile(t, "pending"))
	if err != nil {
		t.Fatalf("Failed to create the import session: %v", err)
	}
	if err = active.Cleanup(); !errors.Is(err, ErrImportSessionActive) {
		t.Fatalf("Expected ErrImportSessionActive, got %v", err)
	}

	// a completed session can be cleaned up
	session, _, err := c.NewUserImportSession(userImportFile(t, "u1", "u2"))
	if err != nil {
		t.Fatalf("Failed to create the import session: %v", err)
	}
	if err = session.SubmitAll(); err != nil {
		t.Fatalf("Failed to submit the session: %v", err)
	}
	id := session.Id()
	if _, err = c.GetUserImportSession(id); err != nil {
		t.Fatalf("Expected the session %s to exist, got %v", id, err)
	}

	if err = session.Cleanup(); err != nil {
		t.Fatalf("Failed to clean up the session: %v", err)
	}

	// after the cleanup, the session does not exist anymore
	if _, err = c.GetUserImportSession(id); !errors.Is(err, ErrImportSessionNotFound) {
		t.Fatalf("Expected ErrImportSessionNotFound, got %v", err)
	}
	if _, err = session.Progress(); !errors.Is(err, ErrImportSessionNotFound) {
		t.Fatalf("Expected ErrImportSessionNotFound from Progress, got %v", err)
	}
	if _, err = session.SubmitNextBatch(); !errors.Is(err, ErrImportSessionNotFound) {
		t.Fatalf("Expected ErrImportSessionNotFound from SubmitNextBatch, got %v", err)
	}

	// the cleanup does not affect the users that the session created
	users := stub.createdUsers()
	if len(users) != 2 || users[0] != "myorg/u1" || users[1] != "myorg/u2" {
		t.Fatalf("The cleanup must not affect the created users, got %v", users)
	}

	// a failed session can be cleaned up too
	stub.failures = 1
	failed, _, err := c.NewUserImportSession(userImportFile(t, "u3"))
	if err != nil {
		t.Fatalf("Failed to create the import session: %v", err)
	}
	if _, err = failed.SubmitNextBatch(); err == nil || !strings.Contains(err.Error(), "stub") {
		t.Fatalf("Expected the batch to fail, got %v", err)
	}
	if err = failed.Cleanup(); err != nil {
		t.Fatalf("Failed to clean up the failed session: %v", err)
	}
	if _, err = c.GetUserImportSession(failed.Id()); !errors.Is(err, ErrImportSessionNotFound) {
		t.Fatalf("Expected ErrImportSessionNotFound, got %v", err)
	}
}
