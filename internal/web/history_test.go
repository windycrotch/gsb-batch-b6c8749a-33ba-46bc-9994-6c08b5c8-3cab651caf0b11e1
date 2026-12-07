// Copyright 2026 Benjamin Touchard (Kolapsis)
// SPDX-License-Identifier: Apache-2.0

package web

import (
	"testing"
	"time"

	"github.com/kolapsis/palier/internal/plan"
	"github.com/kolapsis/palier/internal/run"
)

var historyNow = time.Date(2026, 11, 28, 15, 40, 0, 0, time.UTC)

func TestPeriodOf(t *testing.T) {
	for _, c := range []struct{ unit, at, from, to, name, when string }{
		{"week", "", "2026-11-23", "2026-11-30", "Nov 23 – 29, 2026", "this week"},
		{"week", "2026-12-02", "2026-11-23", "2026-11-30", "Nov 23 – 29, 2026", "this week"},
		{"week", "2025-12-31", "2025-12-29", "2026-01-05", "Dec 29, 2025 – Jan 4, 2026", "the week of Dec 29"},
		{"week", "2026-10-01", "2026-09-28", "2026-10-05", "Sep 28 – Oct 4, 2026", "the week of Sep 28"},
		{"month", "2026-02-10", "2026-02-01", "2026-03-01", "February 2026", "in February"},
		{"bogus", "nope", "2026-11-01", "2026-12-01", "November 2026", "this month"},
		{"year", "2025-06-01", "2025-01-01", "2026-01-01", "2025", "in 2025"},
	} {
		p := periodOf(c.unit, c.at, historyNow)
		if got := [4]string{p.from.Format(dayLayout), p.to.Format(dayLayout), p.name(), p.when(historyNow)}; got != [4]string{c.from, c.to, c.name, c.when} {
			t.Errorf("%s %q: got %q", c.unit, c.at, got)
		}
	}
}

func TestHistoryCounts(t *testing.T) {
	at := func(hm string) string { return "2026-11-28T" + hm + ":00Z" }
	runs := []run.View{
		{ID: 4, Stack: "a", Status: run.Done, DryRun: true, Started: at("14:00"), Finished: at("14:01")},
		{ID: 3, Stack: "a", Status: run.RolledBack, Started: at("12:00"), Finished: at("12:05"), Steps: []string{"1", "2"}, StepsDone: 1, ChangesApplied: 1,
			Changes: []plan.Change{{Service: "app", From: "1.0", To: "1.1"}, {Service: "db", From: "15", To: "16"}}},
		{ID: 2, Stack: "b", Status: run.Abandoned, Started: at("10:00"), Finished: at("10:00"), Changes: []plan.Change{{Service: "web", From: "2", To: "3"}}},
		{ID: 1, Stack: "b", Status: run.Done, Started: at("09:00"), Finished: at("09:02"), Steps: []string{"1"}, StepsDone: 1, ChangesApplied: 1,
			Changes: []plan.Change{{Service: "web", From: "1", To: "2"}}},
	}
	h := periodOf("month", "", historyNow).build(runs, []run.Archive{{Run: 1, Service: "db"}}, "", false, historyNow)
	if h.Total != 3 || h.Completed != 1 || h.Back != 1 || h.Moved != 2 || h.Touched != 2 || h.Median != "2 min" || h.Count != 4 {
		t.Errorf("counts: %+v", h)
	}
	if want := "1 completed, 1 rolled back and 1 abandoned before anything changed. The rollback brought its stack back to its last verified step. Plus 1 dry run."; h.Summary != want {
		t.Errorf("summary %q", h.Summary)
	}
	if len(h.Days) != 1 || h.Days[0].Title != "Today" || len(h.Days[0].Entries) != 4 {
		t.Fatalf("days: %+v", h.Days)
	}
	if m := h.Days[0].Entries[1].Moves; len(m) != 2 || m[0].Hops[0].Undone || !m[1].Hops[0].Undone {
		t.Errorf("rolled back moves: %+v", m)
	}
	if e := h.Days[0].Entries[3]; e.Mark != "" || len(e.Backups) != 1 || h.Days[0].Entries[0].Mark != "dry" || h.Days[0].Entries[2].Mark != "none" {
		t.Errorf("marks or backups: %+v", h.Days[0].Entries)
	}
	if b := h.Buckets[27]; len(h.Buckets) != 30 || b.Href != "#d-2026-11-28" || !b.Today || len(b.Entries) != 4 || b.Entries[0].ID != 1 || !h.Buckets[28].Later {
		t.Errorf("buckets: %+v", b)
	}
	if h.Next != "" || h.Prev != "/history?at=2026-10-31&range=month" {
		t.Errorf("prev %q next %q", h.Prev, h.Next)
	}
	if f := periodOf("month", "", historyNow).build(runs, nil, "a", false, historyNow); f.Count != 2 || len(f.Stacks) != 2 {
		t.Errorf("filter: %d runs, stacks %v", f.Count, f.Stacks)
	}
}
