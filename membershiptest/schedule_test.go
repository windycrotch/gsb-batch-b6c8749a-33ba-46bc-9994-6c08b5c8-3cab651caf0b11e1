// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package membershiptest_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/hmdsefi/tenure/core"
)

// scheduleCases are the cases MEM-540 adds, in the order Run starts them.
var scheduleCases = []string{"Schedule/Verbatim", "Schedule/NoFilter", "Schedule/NoTimeViews", "LeaveAt/Set"}

// TestATMEM23Phase2Cases: AT-MEM-23 (steps written from the text of issue #131). The four
// scheduled join and leave cases pass on the static fixture; the mutant filter-schedule fails
// Schedule/NoFilter and time-views fails Schedule/NoTimeViews, each passing the other three;
// with LeaveScheduler hidden, LeaveAt/Set skips with its message and every other case passes;
// and static gives back JoinAt = J + 1ns unchanged.
func TestATMEM23Phase2Cases(t *testing.T) {
	t.Run("static", func(t *testing.T) {
		t.Parallel()
		r := runChild(t, "^TestConformance$")
		for _, c := range scheduleCases {
			if got := r.results["TestConformance/"+c]; got != "PASS" {
				t.Errorf("TestConformance/%s: %s, want PASS", c, got)
			}
		}
		if t.Failed() {
			t.Logf("child output:\n%s", r.out)
		}
	})
	for _, m := range []struct{ name, fails string }{
		{"filter-schedule", "Schedule/NoFilter"},
		{"time-views", "Schedule/NoTimeViews"},
	} {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			parent := "TestMutant/" + m.name
			r := runChild(t, "^TestMutant$/^"+m.name+"$")
			for _, c := range scheduleCases {
				want := "PASS"
				if c == m.fails {
					want = "FAIL"
				}
				if got := r.results[parent+"/"+c]; got != want {
					t.Errorf("%s/%s: %s, want %s", parent, c, got, want)
				}
			}
			if t.Failed() {
				t.Logf("child output:\n%s", r.out)
			}
		})
	}
	t.Run("hidden-scheduler", func(t *testing.T) {
		t.Parallel()
		checkOneSkip(t, "TestChildHiddenScheduler", "LeaveAt/Set",
			"membershiptest: membership does not implement tenure.LeaveScheduler")
	})
	t.Run("nanosecond", func(t *testing.T) {
		g := newGroup(t, wantIDs)
		now := time.Now().UTC().Truncate(time.Millisecond)
		j := now.Add(-time.Hour)
		self := core.Member{ID: "m0", Addr: "10.0.0.1:7000", Slot: -1, JoinAt: j.Add(time.Nanosecond)}
		if err := g.Join(t.Context(), self); err != nil {
			t.Fatalf("Join(ctx, m0 with JoinAt J + 1ns) = %v, want nil", err)
		}
		ch, err := g.Watch(t.Context())
		if err != nil {
			t.Fatalf("Watch(ctx) = %v, want nil", err)
		}
		v := <-ch
		for _, m := range v.Members {
			if m.ID == self.ID {
				if !reflect.DeepEqual(m, self) {
					t.Errorf("view %d: %+v, want %+v", v.Version, m, self)
				}
				if m.JoinAt.Sub(j) != time.Nanosecond {
					t.Errorf("view %d: JoinAt - J = %v, want 1ns", v.Version, m.JoinAt.Sub(j))
				}
				return
			}
		}
		t.Fatalf("view %d: no member m0", v.Version)
	})
}
