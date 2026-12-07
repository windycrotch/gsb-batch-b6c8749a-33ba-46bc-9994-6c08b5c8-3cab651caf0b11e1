// Copyright 2026 Benjamin Touchard (Kolapsis)
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"testing"

	"github.com/kolapsis/palier/internal/inventory"
)

func TestWithStates(t *testing.T) {
	old := &inventory.Stack{Name: "a", Services: []*inventory.Service{{Name: "app", State: "running", Tag: "1.0", Ports: []int{80}}, {Name: "db", State: "running"}}}
	live := &inventory.Stack{Name: "a", Services: []*inventory.Service{{Name: "app", State: "exited"}}}
	got := withStates(old, live)
	if got.Services[0].State != "exited" || got.Services[0].Tag != "1.0" || got.Services[0].Ports != nil || got.Services[1].State != "running" {
		t.Errorf("got %+v %+v", got.Services[0], got.Services[1])
	}
	if old.Services[0].State != "running" {
		t.Error("the snapshot others read was changed")
	}
}
