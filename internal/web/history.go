// Copyright 2026 Benjamin Touchard (Kolapsis)
// SPDX-License-Identifier: Apache-2.0

package web

import (
	"cmp"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/kolapsis/palier/internal/run"
)

const dayLayout = "2006-01-02"

const shownRuns = 50

// History is the page of the runs of one week, month or year.
type History struct {
	Range, Name, When, At, Stack string
	Tabs                         []Tab
	Prev, Next, All              string
	Stacks                       []string
	Buckets                      []Bucket
	Days                         []Day
	Count, Hidden                int
	Total, Completed, Back       int
	Failed, Moved, Touched       int
	Summary, Median, Longest     string
	Error                        string
}

// Tab is one choice of period length.
type Tab struct {
	Label, Href string
	Current     bool
}

// Bucket is one column of the activity chart: a day, or a month of a year.
type Bucket struct {
	Label, Title, Href   string
	Monday, Today, Later bool
	Entries              []*Entry
}

// Day is the runs of one day, newest first.
type Day struct {
	ID, Title, Sub string
	Entries        []*Entry
}

// Entry is one run of the timeline.
type Entry struct {
	run.View
	At      time.Time
	Took    time.Duration
	Mark    string
	Moves   []Move
	Backups []run.Archive
}

// Move is the versions one service of a run went through.
type Move struct {
	Service, From string
	Hops          []Hop
}

// Hop is one version a run moved a service to; Undone when a rollback or a stop left it out.
type Hop struct {
	To     string
	Undone bool
}

var marks = map[string]string{run.Running: "run", run.RolledBack: "warn", run.Stopped: "warn", run.Failed: "bad", run.Abandoned: "none"}

type period struct {
	unit          string
	day, from, to time.Time
}

// periodOf returns the week, month or year that holds the day at, today when at is empty, invalid or to come.
func periodOf(unit, at string, now time.Time) period {
	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	day, err := time.Parse(dayLayout, at)
	if err != nil || day.After(today) {
		day = today
	}
	p := period{unit: unit, day: day}
	switch unit {
	case "week":
		p.from = day.AddDate(0, 0, -(int(day.Weekday())+6)%7)
		p.to = p.from.AddDate(0, 0, 7)
	case "year":
		p.from = time.Date(day.Year(), 1, 1, 0, 0, 0, 0, time.UTC)
		p.to = p.from.AddDate(1, 0, 0)
	default:
		p.unit = "month"
		p.from = time.Date(day.Year(), day.Month(), 1, 0, 0, 0, 0, time.UTC)
		p.to = p.from.AddDate(0, 1, 0)
	}
	return p
}

func (p period) name() string {
	last := p.to.AddDate(0, 0, -1)
	switch {
	case p.unit == "year":
		return p.from.Format("2006")
	case p.unit == "month":
		return p.from.Format("January 2006")
	case p.from.Year() != last.Year():
		return p.from.Format("Jan 2, 2006") + " – " + last.Format("Jan 2, 2006")
	case p.from.Month() != last.Month():
		return p.from.Format("Jan 2") + " – " + last.Format("Jan 2, 2006")
	}
	return p.from.Format("Jan 2") + " – " + last.Format("2, 2006")
}

func (p period) when(now time.Time) string {
	switch {
	case p.from.Equal(periodOf(p.unit, "", now).from):
		return "this " + p.unit
	case p.unit == "week":
		return "the week of " + p.from.Format("Jan 2")
	case p.unit == "month" && p.from.Year() == now.Year():
		return "in " + p.from.Format("January")
	case p.unit == "month":
		return "in " + p.from.Format("January 2006")
	}
	return "in " + p.from.Format("2006")
}

func (p period) next(t time.Time) time.Time {
	if p.unit == "year" {
		return t.AddDate(0, 1, 0)
	}
	return t.AddDate(0, 0, 1)
}

func (h *History) link(unit string, at time.Time, all bool) string {
	q := url.Values{"range": {unit}, "at": {at.Format(dayLayout)}}
	if h.Stack != "" {
		q.Set("stack", h.Stack)
	}
	if all {
		q.Set("all", "1")
	}
	return "/history?" + q.Encode()
}

// build lays out the runs of the period, newest first, keeping those of stack when it is not empty.
func (p period) build(runs []run.View, archives []run.Archive, stack string, all bool, now time.Time) History {
	h := History{Range: p.unit, Name: p.name(), When: p.when(now), At: p.day.Format(dayLayout), Stack: stack}
	for _, u := range []string{"week", "month", "year"} {
		h.Tabs = append(h.Tabs, Tab{strings.ToUpper(u[:1]) + u[1:], h.link(u, p.day, false), u == p.unit})
	}
	h.Prev = h.link(p.unit, p.from.AddDate(0, 0, -1), false)
	if !p.to.After(now) {
		h.Next = h.link(p.unit, p.to, false)
	}
	h.All = h.link(p.unit, p.day, true)

	backups := map[int64][]run.Archive{}
	for _, a := range archives {
		backups[a.Run] = append(backups[a.Run], a)
	}
	var entries []*Entry
	stacks := map[string]bool{}
	for _, v := range runs {
		stacks[v.Stack] = true
		if stack != "" && v.Stack != stack {
			continue
		}
		e := &Entry{View: v, Mark: marks[v.Status], Moves: moves(v), Backups: backups[v.ID]}
		e.At, _ = time.Parse(time.RFC3339, v.Started)
		end, err := time.Parse(time.RFC3339, v.Finished)
		if err != nil {
			end = now
		}
		e.Took = max(end.Sub(e.At), 0)
		if v.DryRun {
			e.Mark = "dry"
		}
		entries = append(entries, e)
	}
	if stack != "" {
		stacks[stack] = true
	}
	h.Stacks = slices.Sorted(maps.Keys(stacks))
	h.count(entries)

	today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	for t := p.from; t.Before(p.to); t = p.next(t) {
		b := Bucket{Label: t.Format("2"), Title: t.Format("Monday, Jan 2"), Monday: t.Weekday() == time.Monday, Today: t.Equal(today), Later: t.After(now)}
		switch p.unit {
		case "week":
			b.Label = t.Format("Mon 2")
		case "year":
			b.Label, b.Title, b.Today = t.Format("Jan"), t.Format("January 2006"), false
			if !b.Later {
				b.Href = h.link("month", t, false)
			}
		}
		end := p.next(t)
		for i := len(entries) - 1; i >= 0; i-- {
			if e := entries[i]; !e.At.Before(t) && e.At.Before(end) {
				b.Entries = append(b.Entries, e)
			}
		}
		if len(b.Entries) > 0 && p.unit != "year" {
			b.Href = "#d-" + t.Format(dayLayout)
		}
		b.Title += ": " + count(len(b.Entries), "run")
		h.Buckets = append(h.Buckets, b)
	}

	h.Count = len(entries)
	if !all && len(entries) > shownRuns {
		entries, h.Hidden = entries[:shownRuns], len(entries)-shownRuns
	}
	for _, e := range entries {
		id := e.At.Format(dayLayout)
		if n := len(h.Days); n == 0 || h.Days[n-1].ID != id {
			h.Days = append(h.Days, dayOf(e.At, today))
		}
		h.Days[len(h.Days)-1].Entries = append(h.Days[len(h.Days)-1].Entries, e)
	}
	return h
}

func dayOf(t, today time.Time) Day {
	d := Day{ID: t.Format(dayLayout), Title: t.Format("Monday, January 2")}
	if t.Year() != today.Year() {
		d.Title += t.Format(", 2006")
	}
	switch day := t.Format(dayLayout); day {
	case today.Format(dayLayout):
		d.Title, d.Sub = "Today", d.Title
	case today.AddDate(0, 0, -1).Format(dayLayout):
		d.Title, d.Sub = "Yesterday", d.Title
	}
	return d
}

// moves chains the changes of a run service by service, marking the versions its rollback or stop left out.
func moves(v run.View) []Move {
	cut := v.Status == run.RolledBack || v.Status == run.Failed || v.Status == run.Stopped
	var out []Move
	for i, c := range v.Changes {
		j := slices.IndexFunc(out, func(m Move) bool { return m.Service == c.Service })
		if j < 0 {
			out, j = append(out, Move{Service: c.Service, From: c.From}), len(out)
		}
		out[j].Hops = append(out[j].Hops, Hop{c.To, cut && i >= v.ChangesApplied})
	}
	return out
}

func (h *History) count(entries []*Entry) {
	var took []*Entry
	touched := map[string]bool{}
	n := map[string]int{}
	dry := 0
	for _, e := range entries {
		if e.DryRun {
			dry++
			continue
		}
		h.Total++
		n[e.Status]++
		if e.Status == run.Done {
			took = append(took, e)
		}
		applied := map[string]bool{}
		for _, c := range e.Changes[:min(e.ChangesApplied, len(e.Changes))] {
			applied[c.Service] = true
		}
		h.Moved += len(applied)
		if len(applied) > 0 {
			touched[e.Stack] = true
		}
	}
	h.Completed, h.Back, h.Failed, h.Touched = n[run.Done], n[run.RolledBack]+n[run.Stopped], n[run.Failed], len(touched)
	if len(took) > 0 {
		slices.SortFunc(took, func(a, b *Entry) int { return cmp.Compare(a.Took, b.Took) })
		h.Median = span(took[len(took)/2].Took)
		h.Longest = took[len(took)-1].Stack + ", " + span(took[len(took)-1].Took)
	}

	var parts []string
	for _, c := range []struct {
		status, text string
	}{{run.Done, "completed"}, {run.Running, "in progress"}, {run.RolledBack, "rolled back"}, {run.Stopped, "stopped after a verified step"}, {run.Failed, "failed"}, {run.Abandoned, "abandoned before anything changed"}} {
		if n[c.status] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n[c.status], c.text))
		}
	}
	var s []string
	if len(parts) > 0 {
		s = append(s, and(parts)+".")
	}
	switch {
	case n[run.Failed] > 0:
		s = append(s, count(n[run.Failed], "rollback")+" did not complete.")
	case n[run.RolledBack] == 1:
		s = append(s, "The rollback brought its stack back to its last verified step.")
	case n[run.RolledBack] > 1:
		s = append(s, "Each rollback brought its stack back to its last verified step.")
	}
	if dry > 0 {
		s = append(s, "Plus "+count(dry, "dry run")+".")
	}
	h.Summary = strings.Join(s, " ")
}

func count(n int, noun string) string { return fmt.Sprintf("%d %s%s", n, noun, plural(n)) }

func and(parts []string) string {
	if len(parts) < 2 {
		return strings.Join(parts, "")
	}
	return strings.Join(parts[:len(parts)-1], ", ") + " and " + parts[len(parts)-1]
}

func (s *server) history(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	now := time.Now().UTC()
	p := periodOf(q.Get("range"), q.Get("at"), now)
	runs, archives, err := s.deps.History(p.from, p.to)
	h := p.build(runs, archives, q.Get("stack"), q.Get("all") != "", now)
	if err != nil {
		h.Error = err.Error()
	}
	s.render(w, http.StatusOK, "history.html", h)
}
