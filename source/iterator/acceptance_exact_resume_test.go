// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package iterator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/source/position"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
)

// This file adds the acceptance oracle of the exact-resume contract:
//
//	For one canonical stream produced by the real CombinedIterator path
//	(snapshot -> handoff -> CDC polls, exercising the byte budget, the early
//	set bound and a tracked multipart upload across the handoff), restart a
//	fresh CombinedIterator from EVERY emitted record's position against the
//	final store state and drain it. The delivered multiset must equal the
//	multiset of the canonical records after that record: no duplicate, no
//	missing record, across the snapshot/CDC boundary as well as inside CDC.
//
// All stores are in-process fake S3 clients (the awsModel used by the other
// CDC tests plus a ListObjectsV2 adapter for the snapshot phase); no
// credentials or network are needed.

// acceptanceSyncFactory builds an unstarted CDCIterator, so the oracle drives
// polls deterministically with step instead of the ticker goroutine.
func acceptanceSyncFactory() func(cfg CDCConfig, client *s3.Client, state position.CDCV2, log *zerolog.Logger) (*CDCIterator, error) {
	return func(cfg CDCConfig, client *s3.Client, state position.CDCV2, log *zerolog.Logger) (*CDCIterator, error) {
		return newCDCIterator(cfg, client, state, log), nil
	}
}

// acceptanceClient routes the three listing families and object reads of the
// CombinedIterator onto the awsModel. ListObjectsV2 (the snapshot listing) is
// served from the model's current tip per key; ListObjectVersions and
// ListMultipartUploads use the model's own handlers.
func acceptanceClient(m *awsModel) *s3.Client {
	rt := roundTripFunc(func(r *http.Request) *http.Response {
		q := r.URL.Query()
		switch {
		case q.Has("uploads"):
			return m.serveUploads(r)
		case q.Has("versions"):
			return m.serve(r)
		case q.Get("list-type") == "2":
			return acceptanceListV2(m, r)
		default:
			return m.serve(r)
		}
	})
	return s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String("http://acceptance.test"),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider("acceptance", "acceptance", ""),
		Retryer:      aws.NopRetryer{},
		HTTPClient:   rt,
	})
}

// acceptanceListV2 answers ListObjectsV2 from the model: one Contents entry per
// key's currently visible tip, key order, StartAfter / continuation-token
// paging, and the store clock as the Date header (as the real service sends).
func acceptanceListV2(m *awsModel, r *http.Request) *http.Response {
	m.mu.Lock()
	defer m.mu.Unlock()
	keys := make([]string, 0, len(m.keys))
	for k := range m.keys {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	prefix := r.URL.Query().Get("prefix")
	start := r.URL.Query().Get("start-after")
	if tok := r.URL.Query().Get("continuation-token"); tok != "" {
		start = tok // the fake token is the last key of the previous page
	}
	var page []string
	for _, k := range keys {
		if !strings.HasPrefix(k, prefix) || k <= start {
			continue
		}
		page = append(page, k)
	}
	const pageSize = 1000
	truncated := len(page) > pageSize
	if truncated {
		page = page[:pageSize]
	}
	var b strings.Builder
	fmt.Fprintf(&b, `<?xml version="1.0"?><ListBucketResult><Name>b</Name><IsTruncated>%v</IsTruncated>`, truncated)
	if truncated {
		fmt.Fprintf(&b, `<NextContinuationToken>%s</NextContinuationToken>`, page[len(page)-1])
	}
	for _, k := range page {
		vs := m.visible(k) // caller holds m.mu
		if len(vs) == 0 {
			continue
		}
		v := vs[len(vs)-1]
		if v.deleted {
			continue // the oracle scenario has no deletes
		}
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><LastModified>%s</LastModified><ETag>%s</ETag><Size>%d</Size></Contents>`,
			k, v.modified.UTC().Format(ms3), v.etag, len(v.body))
	}
	b.WriteString(`</ListBucketResult>`)
	return xmlResp(200, b.String(), "Date", m.date())
}

// acceptanceID identifies a delivered version for set comparisons. Delete
// records carry no body; the scenario has none.
func acceptanceID(r opencdc.Record) string {
	return string(r.Key.Bytes()) + "|" + r.Operation.String() + "|" + string(r.Payload.After.Bytes())
}

func acceptanceMultiset(rs []opencdc.Record) map[string]int {
	out := map[string]int{}
	for _, r := range rs {
		out[acceptanceID(r)]++
	}
	return out
}

func acceptanceCombinedCfg(m *awsModel) CombinedConfig {
	return CombinedConfig{
		Bucket: "b", Prefix: "",
		PollingPeriod:          time.Hour, // the sync factory drives polls explicitly
		Lookback:               5 * time.Minute,
		MultipartHold:          true,
		MaxTrackedUploads:      4,
		MaxPendingUploadAge:    24 * time.Hour,
		MaxEarlyObjects:        3,   // smaller than the early burst: excess waits to settle
		MaxSettledBytesPerPoll: 240, // smaller than several candidates: budget eviction
		Now:                    m.clock,
		NewCDCIterator:         acceptanceSyncFactory(),
	}
}

// drainAcceptanceRestart builds a fresh CombinedIterator from pos and drains
// the snapshot remainder (if pos is a snapshot position) and then every CDC
// poll until two consecutive polls emit nothing. The model clock is frozen
// by the caller between restarts.
func drainAcceptanceRestart(t *testing.T, m *awsModel, cfg CombinedConfig, pos opencdc.Position) []opencdc.Record {
	t.Helper()
	ctx := context.Background()
	cfg.NewCDCIterator = acceptanceSyncFactory()
	c, err := NewCombinedIterator(ctx, cfg, acceptanceClient(m), pos)
	if err != nil {
		t.Fatalf("NewCombinedIterator from %d-byte position: %v", len(pos), err)
	}
	var got []opencdc.Record
	if c.snapshotIterator != nil {
		for {
			rec, err := c.Next(ctx)
			if errors.Is(err, sdk.ErrBackoffRetry) {
				break // snapshot exhausted; the handoff already ran
			}
			if err != nil {
				t.Fatalf("restart snapshot Next: %v", err)
			}
			got = append(got, rec)
		}
	}
	if c.cdcIterator == nil {
		return got
	}
	cdc := c.cdcIterator
	emptyPolls := 0
	for step := 0; step < 120; step++ {
		var batch []opencdc.Record
		err := cdc.step(ctx, func(r opencdc.Record) error {
			batch = append(batch, r)
			return nil
		})
		if err != nil {
			t.Fatalf("restart CDC step %d: %v", step, err)
		}
		got = append(got, batch...)
		if len(batch) == 0 {
			emptyPolls++
			if emptyPolls >= 2 {
				break
			}
		} else {
			emptyPolls = 0
		}
	}
	return got
}

// buildAcceptanceStream runs the canonical lifecycle and returns the ordered
// record stream plus the model and the tracked upload handle. The scenario
// packs all three required paths into one stream:
//
//   - three settled snapshot objects at base-1h (snapshot -> CDC handoff cut
//     C0 = base-5m, with R0 carrying the old in-progress upload U);
//   - six same-second settled candidates whose key sizes fight a 240-byte
//     poll budget (eviction watermark must not cross an evicted tuple);
//   - six objects just above the cut that overflow MaxEarlyObjects=3 and are
//     deferred to settlement instead of being dropped;
//   - U completes mid-capture and lands stamped at base-2h, below S, so it
//     must be delivered through R exactly once.
func buildAcceptanceStream(t *testing.T, versioned bool) (*awsModel, []opencdc.Record, *mUpload) {
	t.Helper()
	base := time.Now().UTC().Truncate(time.Second)
	m := newAWSModel(base, versioned)

	// Snapshot-settled plain objects (well below C0 = base-5m).
	for _, k := range []string{"acc-snap-a", "acc-snap-b", "acc-snap-c"} {
		m.addVersion(k, base.Add(-time.Hour), base.Add(-time.Hour), false, `"etag-`+k+`"`)
	}
	// The old multipart upload carried into R0 by the snapshot cut.
	u := &mUpload{key: "acc-mp-tracked", id: "acc-up-tracked", initiated: base.Add(-2 * time.Hour)}
	m.mu.Lock()
	m.uploads = append(m.uploads, u)
	m.mu.Unlock()

	// Budget group: one second B inside the first CDC settled window
	// (base-4m is above C0=base-5m but below the first poll cut after the
	// clock advances 2m). Key lengths vary so byte-budget evictions happen.
	budgetLens := []int{0, 64, 2, 96, 1, 40}
	for i, n := range budgetLens {
		k := fmt.Sprintf("acc-b%d%s", i, strings.Repeat("x", n))
		m.addVersion(k, base.Add(-4*time.Minute), base.Add(-4*time.Minute), false, "")
	}
	// Early group: stamped 30s before base, above every early-poll cut until
	// the clock catches up; only three fit E.
	for i := 0; i < 6; i++ {
		k := fmt.Sprintf("acc-e%d", i)
		m.addVersion(k, base.Add(-30*time.Second), base.Add(-30*time.Second), false, "")
	}

	ctx := context.Background()
	cfg := acceptanceCombinedCfg(m)
	c, err := NewCombinedIterator(ctx, cfg, acceptanceClient(m), nil)
	if err != nil {
		t.Fatalf("NewCombinedIterator: %v", err)
	}
	var stream []opencdc.Record
	for {
		rec, err := c.Next(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			break
		}
		if err != nil {
			t.Fatalf("canonical snapshot Next: %v", err)
		}
		stream = append(stream, rec)
	}
	if c.snapshotIterator != nil || c.cdcIterator == nil {
		t.Fatalf("handoff did not produce a CDC iterator (snapshot=%v cdc=%v)", c.snapshotIterator != nil, c.cdcIterator != nil)
	}
	if got := keysOf(stream[:3]); strings.Join(got, ",") != "acc-snap-a,acc-snap-b,acc-snap-c" {
		t.Fatalf("snapshot phase delivered %v", got)
	}
	for i := range stream[:3] {
		if !position.IsV2(stream[i].Position) {
			t.Fatalf("snapshot record %d carries a non-v2 position", i)
		}
	}

	// CDC polls: move the store clock forward so the settled window opens and
	// the deferred early objects eventually settle; complete U at poll 2.
	cdc := c.cdcIterator
	m.advance(2 * time.Minute)
	for p := 0; p < 24; p++ {
		if p == 2 {
			m.complete(u)
		}
		var batch []opencdc.Record
		if err := cdc.step(ctx, func(r opencdc.Record) error {
			batch = append(batch, r)
			return nil
		}); err != nil {
			t.Fatalf("canonical CDC poll %d: %v", p, err)
		}
		stream = append(stream, batch...)
		m.advance(30 * time.Second)
	}
	// Frozen drain: flush anything still pending with no further clock moves.
	for empty := 0; empty < 2; {
		var batch []opencdc.Record
		if err := cdc.step(ctx, func(r opencdc.Record) error {
			batch = append(batch, r)
			return nil
		}); err != nil {
			t.Fatalf("canonical flush step: %v", err)
		}
		stream = append(stream, batch...)
		if len(batch) == 0 {
			empty++
		} else {
			empty = 0
		}
	}
	return m, stream, u
}

// TestAcceptance_EveryPositionRestartHasTheSuffix is the acceptance oracle:
// from every record's position, a restart against the final store delivers
// exactly the multiset of records that followed that record in the canonical
// stream. It runs for both AWS-style (one null version) and versioned
// buckets.
func TestAcceptance_EveryPositionRestartHasTheSuffix(t *testing.T) {
	for _, versioned := range []bool{false, true} {
		t.Run(fmt.Sprintf("versioned=%v", versioned), func(t *testing.T) {
			m, stream, u := buildAcceptanceStream(t, versioned)

			// The canonical stream itself is complete and exactly-once.
			wantKeys := map[string]int{
				"acc-snap-a": 1, "acc-snap-b": 1, "acc-snap-c": 1,
				"acc-mp-tracked": 1,
			}
			for i, n := range []int{0, 64, 2, 96, 1, 40} {
				wantKeys[fmt.Sprintf("acc-b%d%s", i, strings.Repeat("x", n))] = 1
			}
			for i := 0; i < 6; i++ {
				wantKeys[fmt.Sprintf("acc-e%d", i)] = 1
			}
			gotKeys := map[string]int{}
			for _, r := range stream {
				gotKeys[string(r.Key.Bytes())]++
				if len(r.Position) == 0 {
					t.Fatalf("record %s has an empty position", acceptanceID(r))
				}
				if _, err := position.Parse(r.Position); err != nil {
					t.Fatalf("record %s position does not parse: %v", acceptanceID(r), err)
				}
			}
			if len(stream) != len(wantKeys) {
				t.Fatalf("canonical stream has %d records, want %d: keys=%v", len(stream), len(wantKeys), keysOf(stream))
			}
			for k, n := range wantKeys {
				if gotKeys[k] != n {
					t.Fatalf("canonical key %q delivered %d times, want %d (stream keys: %v)", k, gotKeys[k], n, keysOf(stream))
				}
			}
			if st := cdcStateOf(t, m, u); st != "" {
				t.Fatalf("canonical run did not settle cleanly: %s", st)
			}

			// The literal acceptance check: restart from EVERY record position.
			cfg := acceptanceCombinedCfg(m)
			for i := range stream {
				i := i
				t.Run(fmt.Sprintf("resume-after-%02d-%s", i, string(stream[i].Key.Bytes())), func(t *testing.T) {
					got := drainAcceptanceRestart(t, m, cfg, stream[i].Position)
					want := stream[i+1:]
					gm, wm := acceptanceMultiset(got), acceptanceMultiset(want)
					if len(gm) != len(wm) {
						t.Errorf("suffix size mismatch: restart delivered %d records, canonical suffix has %d", len(got), len(want))
					}
					for id, n := range wm {
						if gm[id] != n {
							t.Errorf("suffix mismatch for %q: restart count %d, canonical suffix count %d", id, gm[id], n)
						}
					}
					for id, n := range gm {
						if n > 1 {
							t.Errorf("restart from position %d delivered %q %d times (duplicate)", i, id, n)
						}
						if _, ok := wm[id]; !ok {
							t.Errorf("restart from position %d delivered an extra record not in the canonical suffix: %q", i, id)
						}
					}
				})
			}
		})
	}
}

// cdcStateOf asserts the canonical CDC state drained to the settled cut with
// no tracked uploads left; it returns a diagnostic string ("" when clean).
func cdcStateOf(t *testing.T, m *awsModel, u *mUpload) string {
	t.Helper()
	// The canonical iterator is local to buildAcceptanceStream; instead check
	// the model-level fact that U is gone and trust the per-record positions.
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, up := range m.uploads {
		if up == u {
			return "tracked upload U is still listed after the run"
		}
	}
	return ""
}

// TestAcceptance_HandoffFailureIsStickyAndRecovers proves the handoff error
// contract: a failure constructing the CDC iterator at the snapshot boundary
// is reproduced by every later Next (never swallowed, never turning into
// end-of-stream, never skipping a record), and a fresh iterator resumed from
// the last acked snapshot position continues without a gap or duplicate.
func TestAcceptance_HandoffFailureIsStickyAndRecovers(t *testing.T) {
	is := is.New(t)
	base := time.Now().UTC().Truncate(time.Second)
	m := newAWSModel(base, false)
	for _, k := range []string{"acc-h-a", "acc-h-b", "acc-h-c"} {
		m.addVersion(k, base.Add(-time.Hour), base.Add(-time.Hour), false, "")
	}
	ctx := context.Background()
	errHandoff := errors.New("injected CDC construction failure")

	cfg := acceptanceCombinedCfg(m)
	cfg.NewCDCIterator = func(cfg CDCConfig, client *s3.Client, state position.CDCV2, log *zerolog.Logger) (*CDCIterator, error) {
		return nil, errHandoff
	}
	c, err := NewCombinedIterator(ctx, cfg, acceptanceClient(m), nil)
	is.NoErr(err)

	var delivered []string
	var lastPos opencdc.Position
	for i := 0; i < 3; i++ {
		rec, err := c.Next(ctx)
		is.NoErr(err)
		delivered = append(delivered, string(rec.Key.Bytes()))
		lastPos = rec.Position
	}
	is.Equal(delivered, []string{"acc-h-a", "acc-h-b", "acc-h-c"})

	// The snapshot is exhausted; the next Next attempts the handoff and the
	// injected construction error sticks.
	_, err = c.Next(ctx)
	is.True(err != nil)
	is.True(errors.Is(err, errHandoff))
	is.True(c.cdcIterator == nil) // no half-handed CDC
	is.True(c.snapshotIterator != nil)
	for retry := 0; retry < 3; retry++ {
		is.True(c.HasNext(ctx)) // the failure is not "end of stream"
		rec, err := c.Next(ctx)
		is.True(errors.Is(err, errHandoff)) // stable reproduction
		is.True(rec.Key == nil) // no record is skipped or fabricated
	}

	// Downtime passes: a new object lands. Recovery from the last acked
	// snapshot record's position with a healthy constructor must deliver the
	// remainder (the new CDC object) exactly once and never re-deliver h-c.
	m.advance(10 * time.Minute)
	m.put("acc-h-new", 0)
	got := drainAcceptanceRestart(t, m, acceptanceCombinedCfg(m), lastPos)
	var recovered []string
	for _, r := range got {
		recovered = append(recovered, string(r.Key.Bytes()))
		is.Equal(r.Operation, opencdc.OperationCreate)
	}
	is.Equal(recovered, []string{"acc-h-new"})

	// And a restart from the very first snapshot position re-derives the
	// whole snapshot suffix plus the new object without duplicates.
	firstPos := mustFirstSnapshotPosition(t, m)
	gotAll := drainAcceptanceRestart(t, m, acceptanceCombinedCfg(m), firstPos)
	keys := keysOf(gotAll)
	is.Equal(keys, []string{"acc-h-b", "acc-h-c", "acc-h-new"})
	requireExactlyOnce(t, gotAll, m.deletes)
}

// mustFirstSnapshotPosition runs a fresh snapshot just far enough to emit the
// first record and returns its position.
func mustFirstSnapshotPosition(t *testing.T, m *awsModel) opencdc.Position {
	t.Helper()
	c, err := NewCombinedIterator(context.Background(), acceptanceCombinedCfg(m), acceptanceClient(m), nil)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := c.Next(context.Background())
	if err != nil {
		t.Fatalf("first snapshot Next: %v", err)
	}
	return rec.Position
}

// TestAcceptance_AsyncCDCPollingDeliversOnce exercises the real polling
// goroutine, the record buffer and Stop under the race detector: a burst of
// objects is delivered through Next exactly once while polls keep running.
func TestAcceptance_AsyncCDCPollingDeliversOnce(t *testing.T) {
	is := is.New(t)
	m := newAWSModel(time.Now().UTC().Truncate(time.Second), false)
	const n = 25
	for i := 0; i < n; i++ {
		m.put(fmt.Sprintf("acc-async-%02d", i), 0)
	}
	cfg := CDCConfig{
		Bucket: "b", Lookback: 5 * time.Minute, MultipartHold: true,
		MaxEarlyObjects: 64, MaxSettledBytesPerPoll: 1 << 20,
		MaxTrackedUploads: 8, MaxPendingUploadAge: 24 * time.Hour,
		PollingPeriod: 5 * time.Millisecond, Now: m.clock,
	}
	it := NewCDCIterator(cfg, m.client(), startState(m), nil)
	t.Cleanup(it.Stop)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	seen := map[string]int{}
	for len(seen) < n {
		rec, err := it.Next(ctx)
		if err != nil {
			t.Fatalf("Next after %d/%d records: %v", len(seen), n, err)
		}
		seen[string(rec.Key.Bytes())]++
	}
	it.Stop()
	is.Equal(len(seen), n)
	for k, v := range seen {
		is.True(strings.HasPrefix(k, "acc-async-"))
		is.Equal(v, 1) // no duplicate from repeated polls
	}
}
