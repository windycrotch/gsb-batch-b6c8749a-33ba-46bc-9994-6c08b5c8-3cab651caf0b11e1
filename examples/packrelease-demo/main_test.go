// SPDX-License-Identifier: GPL-3.0-or-later

package main

import "testing"

// TestDemoScenario runs the repeatable local sample end to end. It prepares
// generations in a fresh temporary directory and exercises successful switch,
// failed-switch rollback and switch/download concurrency; a non-zero execute
// code means one of the invariants was violated.
func TestDemoScenario(t *testing.T) {
	if code := execute(); code != 0 {
		t.Fatalf("packrelease-demo scenario failed with exit code %d", code)
	}
}
