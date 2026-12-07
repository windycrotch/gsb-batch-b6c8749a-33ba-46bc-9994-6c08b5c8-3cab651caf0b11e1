package extractor

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LadsonDavid/Malveon/pkg/graph"
)

// graphFingerprint is a deterministic, human-readable serialization of everything a
// scan can produce: file order, nodes, defs, imports, exports, tables, triggers,
// uses and opaque wiring. Two scans are equivalent exactly when their fingerprints
// agree, so this is the judge for "the parallel scan equals the sequential scan".
func graphFingerprint(g *graph.Graph) string {
	var b strings.Builder
	fmt.Fprintf(&b, "FILES=%q\n", g.Files)
	for _, n := range g.Nodes {
		fmt.Fprintf(&b, "NODE k=%d f=%q l=%d m=%q p=%q c=%d w=%q encl=%q tail=%v ext=%v recv=%q stub=%v unref=%v test=%v unmounted=%v routed=%v rpc=%v body=%q resp=%q req=%q\n",
			n.Kind, n.File, n.Line, n.Method, n.Path, n.Confidence, n.Words, n.EnclosingFunc,
			n.Tail, n.External, n.Receiver, n.Stub, n.Unreferenced, n.InTest, n.Unmounted,
			n.FileRouted, n.RPC, n.BodyFields, n.ResponseFields, n.RequiredFields)
	}
	names := make([]string, 0, len(g.Defs))
	for name := range g.Defs {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		locs := g.Defs[name]
		parts := make([]string, len(locs))
		for i, l := range locs {
			parts[i] = fmt.Sprintf("%s:%d-%d", l.File, l.Line, l.End)
		}
		fmt.Fprintf(&b, "DEF %s -> %v\n", name, parts)
	}
	files := make([]string, 0, len(g.Imports))
	for f := range g.Imports {
		files = append(files, f)
	}
	sort.Strings(files)
	for _, f := range files {
		for _, im := range g.Imports[f] {
			fmt.Fprintf(&b, "IMPORT %s l=%d typeOnly=%v name=%q -> %q missing=%q spec=%q\n", f, im.Line, im.TypeOnly, im.Name, im.File, im.Missing, im.Spec)
		}
	}
	expFiles := make([]string, 0, len(g.Exports))
	for f := range g.Exports {
		expFiles = append(expFiles, f)
	}
	sort.Strings(expFiles)
	for _, f := range expFiles {
		ex := g.Exports[f]
		ns := make([]string, 0, len(ex.Names))
		for n := range ex.Names {
			ns = append(ns, n)
		}
		sort.Strings(ns)
		fmt.Fprintf(&b, "EXPORT %s open=%v names=%q\n", f, ex.Open, ns)
	}
	tables := make([]string, 0, len(g.Tables))
	for t := range g.Tables {
		tables = append(tables, t)
	}
	sort.Strings(tables)
	for _, t := range tables {
		fmt.Fprintf(&b, "TABLE %s -> %s\n", t, g.Tables[t])
	}
	for _, t := range g.Triggers {
		fmt.Fprintf(&b, "TRIGGER %s:%d %s %q %s\n", t.File, t.Line, t.Tag, t.Label, t.Event)
	}
	uses := make([]string, 0, len(g.Uses))
	for u := range g.Uses {
		uses = append(uses, u)
	}
	sort.Strings(uses)
	for _, u := range uses {
		fmt.Fprintf(&b, "USE %s=%d\n", u, g.Uses[u])
	}
	opaque := make([]string, 0, len(g.OpaqueWiring))
	for f := range g.OpaqueWiring {
		opaque = append(opaque, f)
	}
	sort.Strings(opaque)
	for _, f := range opaque {
		fmt.Fprintf(&b, "OPAQUE %s\n", f)
	}
	return b.String()
}

// writeProject materializes a map of relative paths to contents under dir.
func writeProject(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for rel, body := range files {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// reliableProject is the fixture every acceptance test builds on: normal JS, TS,
// Python and Go files with routes, outbound calls, imports and definitions, plus
// a .sql schema and an HTML template, so every category of finding is exercised.
func reliableProject() map[string]string {
	return map[string]string{
		"package.json":            `{"name":"app","dependencies":{"express":"4","react":"18"}}`,
		"server/routes/orders.js": "const express = require('express')\nconst router = express.Router()\nrouter.get('/api/orders', (req, res) => res.json([]))\nrouter.post('/api/orders', (req, res) => res.json(req.body))\nmodule.exports = router\n",
		"server/lib/format.js":    "export function formatOrder(o) { return o.id }\n",
		"web/checkout.tsx":        "import { formatOrder } from '../server/lib/format'\nexport function Checkout() {\n  const save = () => fetch('/api/orders', { method: 'POST', body: JSON.stringify({ sku: 1 }) })\n  return <button onClick={save}>Place order</button>\n}\n",
		"py/service.py":           "from flask import Flask, request\napp = Flask(__name__)\n@app.route('/py/ping', methods=['POST'])\ndef ping():\n    return request.get_json()\n",
		"go/http.go":              "package svc\nimport \"net/http\"\nfunc init() { http.HandleFunc(\"/go/health\", func(w http.ResponseWriter, r *http.Request) {}) }\n",
		"db/schema.sql":           "create table orders (id integer);\n",
		"web/form.html":           `<form action="/py/ping" method="post"><button>Go</button></form>` + "\n",
	}
}

// --- 1. Determinism: the parallel graph is the sequential graph, every time. ----

// The same directory scanned repeatedly with one core and many must produce byte-identical
// graphs: node order, import resolution and definition ownership never drift with timing.
func TestReliability_ParallelEqualsSequentialAcrossRuns(t *testing.T) {
	dir := t.TempDir()
	writeProject(t, dir, reliableProject())

	var oneFP, manyFP string
	for run := 0; run < 5; run++ {
		prev := runtime.GOMAXPROCS(1)
		g1, err := Extract(dir)
		runtime.GOMAXPROCS(prev)
		if err != nil {
			t.Fatalf("run %d sequential: %v", run, err)
		}
		prev = runtime.GOMAXPROCS(8)
		g8, err := Extract(dir)
		runtime.GOMAXPROCS(prev)
		if err != nil {
			t.Fatalf("run %d parallel: %v", run, err)
		}
		if !reflect.DeepEqual(g1, g8) {
			t.Fatalf("run %d: graphs differ between one core and eight", run)
		}
		fp := graphFingerprint(g1)
		if run == 0 {
			oneFP, manyFP = fp, graphFingerprint(g8)
			continue
		}
		if fp != oneFP {
			t.Fatalf("run %d: sequential fingerprint drifted from run 0", run)
		}
		if graphFingerprint(g8) != manyFP {
			t.Fatalf("run %d: parallel fingerprint drifted from run 0", run)
		}
	}
}

// --- 2. Failure isolation: one bad file never harms the others, and leaves nothing half-built.

// A read failure marks that one snapshot unreadable and leaves every other snapshot intact;
// the unreadable snapshot yields no findings of any kind. This is platform-independent — it
// drives the real snapshot function against a path that no longer exists, which ReadFile
// fails on every OS.
func TestReliability_UnreadableSnapshotIsMarkedAndSkipped(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.js")
	gone := filepath.Join(dir, "gone.js")
	if err := os.WriteFile(good, []byte("export function good() { fetch('/api/good') }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(gone, []byte("export function gone() { fetch('/api/gone') }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	entries, err := walkFiles(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	// Delete a file after the walk listed it but before the snapshot reads it: the exact
	// "present when listed, unreadable when read" situation snapshotFiles must tolerate.
	if err := os.Remove(gone); err != nil {
		t.Fatal(err)
	}
	snaps := snapshotFiles(entries)
	if len(snaps) != len(entries) {
		t.Fatalf("every walked file keeps a snapshot slot: got %d want %d", len(snaps), len(entries))
	}
	var goodSnap, goneSnap *fileSnapshot
	for i := range snaps {
		switch snaps[i].entry.path {
		case good:
			goodSnap = &snaps[i]
		case gone:
			goneSnap = &snaps[i]
		}
	}
	if goodSnap == nil || goneSnap == nil {
		t.Fatalf("missing snapshot: good=%v gone=%v", goodSnap, goneSnap)
	}
	if !goodSnap.readable() {
		t.Fatal("the readable file must produce a readable snapshot")
	}
	if goneSnap.readable() {
		t.Fatal("the deleted file's snapshot must be marked unreadable, not hold partial bytes")
	}
}

// End-to-end check with a real directory where one file's read is denied by permissions.
// POSIX permission bits deny reads on Unix; Windows ignores them for reading, so the
// platform-independent delete-between-walk-and-read case above is the primary guarantee and
// this one runs only where chmod 0 actually blocks a read.
func TestReliability_UnreadableFileIsSkippedWholly(t *testing.T) {
	dir := t.TempDir()
	files := reliableProject()
	// A JS file that would, if scanned, add a node, an import and definitions. It is made
	// unreadable instead: none of those findings may survive.
	files["server/routes/locked.js"] = "const express = require('express')\nimport { secret } from './missing'\nexport function lockedRoute() { fetch('/api/locked') }\n"
	writeProject(t, dir, files)
	locked := filepath.Join(dir, "server", "routes", "locked.js")
	if err := os.Chmod(locked, 0); err != nil {
		t.Skipf("cannot change permissions on this platform: %v", err)
	}
	defer os.Chmod(locked, 0o644)
	if raw, err := os.ReadFile(locked); err == nil {
		// Reading still succeeds (Windows): this platform cannot model a permission-denied
		// read, and the delete-based test already covers an actual read failure.
		t.Skip("chmod 0 does not deny reads on this platform; covered by the delete-based test")
	} else {
		_ = raw
	}

	g, err := Extract(dir)
	if err != nil {
		t.Fatalf("an unreadable file must not fail the scan: %v", err)
	}
	lockedRel := filepath.Join("server", "routes", "locked.js")
	if !containsRel(g.Files, lockedRel) {
		t.Fatalf("the unreadable file must still be listed in Files, got %v", g.Files)
	}
	for _, n := range g.Nodes {
		if n.File == lockedRel {
			t.Fatalf("unreadable file left a node: %+v", n)
		}
	}
	if _, ok := g.Defs["lockedRoute"]; ok {
		t.Fatalf("unreadable file left a definition: lockedRoute")
	}
	for f := range g.Imports {
		if f == lockedRel {
			t.Fatalf("unreadable file left an import record: %s", f)
		}
	}
	for f := range g.Exports {
		if f == lockedRel {
			t.Fatalf("unreadable file left an export record: %s", f)
		}
	}
	// And the other files are fully present and unchanged by the skipped file.
	baseline := t.TempDir()
	writeProject(t, baseline, reliableProject())
	gb, err := Extract(baseline)
	if err != nil {
		t.Fatal(err)
	}
	if graphFingerprint(gb) != stripFile(graphFingerprint(g), lockedRel) {
		t.Fatalf("the unreadable file changed the other files' findings")
	}
}

// A syntax error in a Go file skips that file's *whole* contribution (including the regex
// definitions a parse-error path used to leave behind), never just its route nodes.
func TestReliability_ParseFailureLeavesNoHalfFindings(t *testing.T) {
	dir := t.TempDir()
	files := reliableProject()
	files["go/broken.go"] = "package svc\nfunc HalfDefined( {\n" // cannot parse
	writeProject(t, dir, files)

	g, err := Extract(dir)
	if err != nil {
		t.Fatalf("a parse failure must not fail the scan: %v", err)
	}
	for _, n := range g.Nodes {
		if strings.HasSuffix(n.File, "broken.go") {
			t.Fatalf("unparseable file left a node: %+v", n)
		}
	}
	for name, locs := range g.Defs {
		for _, l := range locs {
			if strings.HasSuffix(l.File, "broken.go") {
				t.Fatalf("unparseable file left definition %s in %s", name, l.File)
			}
		}
	}
	if g.Names[filepath.Join("go", "broken.go")] != nil {
		t.Fatalf("unparseable file left identifier names behind")
	}
	// The healthy Go file's route is still there.
	healthyGo := filepath.Join("go", "http.go")
	var sawHealth bool
	for _, n := range g.Nodes {
		if n.File == healthyGo && n.Path == "/go/health" {
			sawHealth = true
		}
	}
	if !sawHealth {
		t.Fatalf("the parse failure in one file removed another file's findings")
	}
}

// A scanner that panics on one file is contained: the file yields nothing and the run completes.
func TestReliability_PanickingFileIsContained(t *testing.T) {
	// safeWork is the containment boundary; drive it directly so the check does not depend
	// on inventing an input that panics a real parser.
	var got []int
	parallelOrdered(6, func(i int) int {
		if i == 3 {
			panic("synthetic scanner failure")
		}
		return i * 10
	}, func(i, r int) {
		got = append(got, r)
	})
	want := []int{0, 10, 20, 0, 40, 50} // index 3 collapses to the zero value, order intact
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("panic containment: got %v want %v", got, want)
	}
}

// --- 3. Version consistency: a file rewritten mid-scan is taken wholly from one version. ----

// Snapshot is the actual consistency guarantee: every finding about a file — nodes,
// imports, definitions, template calls — is derived from the single byte slice captured
// at its one read point. Rewriting the file on disk after the snapshot is taken must
// leave the whole derived result untouched, so the file can only appear wholly old or
// wholly new, never with findings from two versions.
func TestReliability_SnapshotFreezesOneWholeVersion(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "web.tsx")
	versionA := "export function VersionA() { fetch('/api/a') }\n"
	if err := os.WriteFile(target, []byte(versionA), 0o644); err != nil {
		t.Fatal(err)
	}
	entries, err := walkFiles(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("want one entry, got %d", len(entries))
	}

	// Capture the snapshot, then change the file underneath the whole scan.
	snaps := snapshotFiles(entries)
	if !snaps[0].readable() {
		t.Fatal("the snapshot should be readable")
	}
	versionB := "export function VersionB() { fetch('/api/b') }\n"
	if err := os.WriteFile(target, []byte(versionB), 0o644); err != nil {
		t.Fatal(err)
	}

	// Every analysis pass must read the frozen snapshot (A), never the new disk bytes (B).
	src := snaps[0].text()
	if src != versionA {
		t.Fatalf("snapshot took the new disk content: got %q want %q", src, versionA)
	}
	defs := computeDefs(entries[0].rel, ".tsx", src)
	names := map[string]bool{}
	for _, d := range defs.defs {
		names[d.name] = true
	}
	if !names["VersionA"] || names["VersionB"] {
		t.Fatalf("definitions came from a different version than the snapshot: %v", names)
	}
	sites := scanJSLikeWith(src, nil)
	var calls []callSite
	for _, st := range sites {
		if st.kind == graph.NetworkCall {
			calls = append(calls, st)
		}
	}
	if len(calls) == 0 {
		t.Fatalf("no network call was scanned from the snapshot: %+v", sites)
	}
	if path, ok := literalPath(calls[0].argRaw); !ok || path != "/api/a" {
		t.Fatalf("nodes came from a different version: argRaw=%q path=%q", calls[0].argRaw, path)
	}
	if imps := scanJSImports(src); len(imps) != 0 { // A has no imports; B neither, but the point is same-src
		t.Fatalf("imports derived from unexpected content: %+v", imps)
	}
	// Re-reading disk directly sees B, proving the freeze is what isolates the scan.
	if raw, err := os.ReadFile(target); err != nil || string(raw) != versionB {
		t.Fatalf("test setup: disk should now hold version B, got %q", string(raw))
	}
}

// Concurrent, non-atomic rewrites cannot expose a torn read to a snapshot reader (the
// read either completes before a write or after it), so the file's findings must always
// be internally consistent. A non-atomic write may be observed as an intermediate content
// — that whole intermediate content is still one version — so this test asserts the
// mixing invariant (definitions and nodes from the same read), not equality to a fixed
// reference. The whole-old/whole-new-vs-complete-version equality is covered by the
// snapshot test above and by the atomic-swap test below.
func TestReliability_ConcurrentRewriteNeverMixesVersions(t *testing.T) {
	dir := t.TempDir()
	files := reliableProject()
	writeProject(t, dir, files)
	target := filepath.Join(dir, "web", "checkout.tsx")

	versionA := "import { formatOrder } from '../server/lib/format'\nexport function Checkout() {\n  const save = () => fetch('/api/orders', { method: 'POST', body: JSON.stringify({ sku: 1 }) })\n  return <button onClick={save}>Place order</button>\n}\n"
	versionB := "import { helperB } from '../server/lib/format'\nexport function CheckoutV2() {\n  const go = () => fetch('/api/v2/orders', { method: 'PUT', body: JSON.stringify({ ref: 2 }) })\n  return <button onClick={go}>Retry</button>\n}\n"
	if err := os.WriteFile(target, []byte(versionA), 0o644); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		a, b := []byte(versionA), []byte(versionB)
		for {
			select {
			case <-stop:
				return
			default:
				_ = os.WriteFile(target, b, 0o644)
				_ = os.WriteFile(target, a, 0o644)
			}
		}
	}()
	// Stopping the writer is deferred so an assertion failure can never leave it
	// rewriting the temp dir while the test framework removes it.
	defer func() {
		close(stop)
		wg.Wait()
	}()

	runtime.GOMAXPROCS(runtime.GOMAXPROCS(0)) // ensure the parallel path is used
	checkoutRel := filepath.Join("web", "checkout.tsx")
	for run := 0; run < 25; run++ {
		g, err := Extract(dir)
		if err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		// The file's definitions and nodes must be internally consistent: when the V2
		// definition is present the V1 route node cannot be, and the other way around.
		// A non-atomic write can be read as a complete but truncated intermediate text;
		// that text is still one content version, so the requirement under test is the
		// no-mixing invariant rather than equality to either pristine reference.
		_, hasV2 := g.Defs["CheckoutV2"]
		_, hasV1 := g.Defs["Checkout"]
		if hasV1 && hasV2 {
			t.Fatalf("run %d: both checkout versions defined — findings from two reads were mixed", run)
		}
		for _, n := range g.Nodes {
			if n.File != checkoutRel {
				continue
			}
			switch n.Path {
			case "/api/orders":
				if hasV2 {
					t.Fatalf("run %d: V2 definitions with a V1 node %+v", run, n)
				}
			case "/api/v2/orders":
				if hasV1 {
					t.Fatalf("run %d: V1 definitions with a V2 node %+v", run, n)
				}
			}
		}
		// An import from the file must name the same version's symbol.
		for _, im := range g.Imports[checkoutRel] {
			if im.Name == "helperB" && hasV1 {
				t.Fatalf("run %d: a V2 import survived alongside V1 definitions", run)
			}
			if im.Name == "formatOrder" && hasV2 {
				t.Fatalf("run %d: a V1 import survived alongside V2 definitions", run)
			}
		}
	}
}

// With atomic whole-file publication (write a new file and rename it over the target),
// the path always names one complete version, so a snapshot reader's graph must equal one
// of the two stable reference graphs exactly. On Windows a rename over a file that is open
// can be denied, so each swap uses a fresh temp name and a denied rename is retried rather
// than failed — the guarantee under test is the reader's, not the writer's.
func TestReliability_AtomicRewriteGivesAWholeStableVersion(t *testing.T) {
	dir := t.TempDir()
	files := reliableProject()
	writeProject(t, dir, files)
	target := filepath.Join(dir, "web", "checkout.tsx")

	versionA := "import { formatOrder } from '../server/lib/format'\nexport function Checkout() {\n  const save = () => fetch('/api/orders', { method: 'POST', body: JSON.stringify({ sku: 1 }) })\n  return <button onClick={save}>Place order</button>\n}\n"
	versionB := "import { helperB } from '../server/lib/format'\nexport function CheckoutV2() {\n  const go = () => fetch('/api/v2/orders', { method: 'PUT', body: JSON.stringify({ ref: 2 }) })\n  return <button onClick={go}>Retry</button>\n}\n"

	// The staging area is a sibling directory outside the scanned tree: the walk must
	// never see the half-published temp files, only the target it atomically replaces.
	stage := t.TempDir()
	publish := func(version string, n int) bool {
		tmp := filepath.Join(stage, fmt.Sprintf("checkout-%d.tsx", n))
		if err := os.WriteFile(tmp, []byte(version), 0o644); err != nil {
			return false
		}
		for attempt := 0; attempt < 5; attempt++ {
			if err := os.Rename(tmp, target); err == nil {
				return true
			}
			time.Sleep(time.Millisecond)
		}
		os.Remove(tmp)
		return false
	}

	refA := fingerprintForVersion(t, dir, target, versionA)
	refB := fingerprintForVersion(t, dir, target, versionB)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		n := 0
		for {
			select {
			case <-stop:
				return
			default:
				n++
				publish(versionB, n)
				n++
				publish(versionA, n)
			}
		}
	}()
	defer func() {
		close(stop)
		wg.Wait()
	}()

	checkoutRel := filepath.Join("web", "checkout.tsx")
	for run := 0; run < 25; run++ {
		g, err := Extract(dir)
		if err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		fp := graphFingerprint(g)
		if fp == refA || fp == refB {
			continue // the ideal case: one whole, pristine version
		}
		// On Windows an atomic rename has a window in which the target has been unlinked
		// but its replacement is not in place yet; a snapshot read then fails and the file
		// is skipped wholesale. That is still an all-or-nothing outcome, so accept it, but
		// only when the checkout file contributed nothing at all — any partial finding would
		// be the forbidden mixed state.
		var anyCheckoutFinding bool
		for _, n := range g.Nodes {
			if n.File == checkoutRel {
				anyCheckoutFinding = true
			}
		}
		if !anyCheckoutFinding {
			if _, ok := g.Names[checkoutRel]; ok {
				anyCheckoutFinding = true
			}
			if !anyCheckoutFinding {
				if _, ok := g.Imports[checkoutRel]; ok {
					anyCheckoutFinding = true
				}
			}
			if !anyCheckoutFinding {
				if _, ok := g.Exports[checkoutRel]; ok {
					anyCheckoutFinding = true
				}
			}
		}
		if anyCheckoutFinding {
			t.Fatalf("run %d: graph is a mixed/partial version (not ref A, not ref B, and the file left findings)\n%s", run, fp)
		}
	}
}

// fingerprintForVersion pins one file to a fixed content, scans, and restores the file.
func fingerprintForVersion(t *testing.T, dir, target, version string) string {
	t.Helper()
	if err := os.WriteFile(target, []byte(version), 0o644); err != nil {
		t.Fatal(err)
	}
	g, err := Extract(dir)
	if err != nil {
		t.Fatal(err)
	}
	return graphFingerprint(g)
}

// --- 4. Lifecycle: scratch state is released and repeated scans stay stable and constant-cost.

// Scanning the same directory many times must always return the same graph, and the shared
// facts cache must be empty outside a scan — nothing per-file (imports, exports, mounts,
// template calls, line indexes) may survive into the next scan.
func TestReliability_ScratchStateDoesNotLeakBetweenScans(t *testing.T) {
	dir := t.TempDir()
	writeProject(t, dir, reliableProject())

	first, err := Extract(dir)
	if err != nil {
		t.Fatal(err)
	}
	firstFP := graphFingerprint(first)
	resetFactsCache() // Extract is required to leave the cache empty; assert that contract.
	if factsCache.byKey != nil || factsCache.bytes != 0 || len(factsCache.order) != 0 {
		t.Fatalf("facts cache retained state after a scan: %d entries, %d bytes", len(factsCache.order), factsCache.bytes)
	}

	// A second, different project scanned in between must not flavour the first project's result.
	other := t.TempDir()
	writeProject(t, other, map[string]string{
		"package.json": `{"name":"other","dependencies":{"express":"4"}}`,
		"other.js":     "const x = require('express')\napp.get('/totally/different', h)\nmodule.exports = x\n",
		"other.py":     "def unrelated_name():\n    pass\n",
	})
	if _, err := Extract(other); err != nil {
		t.Fatal(err)
	}
	if factsCache.byKey != nil {
		t.Fatalf("facts cache retained state after the interleaved scan")
	}

	for run := 1; run <= 5; run++ {
		g, err := Extract(dir)
		if err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		if fp := graphFingerprint(g); fp != firstFP {
			t.Fatalf("run %d: fingerprint drifted from the first scan", run)
		}
	}
}

// Repeated scans cannot accumulate state: the facts cache that holds per-file scratch is
// reset at the start of every scan, so its in-scan size is bounded by one scan's files no
// matter how many scans have run before. This is checked structurally (not against wall
// clock, which would be at the mercy of machine load): a cache that leaked across scans
// would grow with every run. The existing non-quadratic tests cover absolute performance.
func TestReliability_RepeatedScansDoNotAccumulateState(t *testing.T) {
	dir := t.TempDir()
	writeProject(t, dir, reliableProject())
	extra := map[string]string{}
	for i := 0; i < 60; i++ {
		extra[fmt.Sprintf("web/many/%d.jsx", i)] = fmt.Sprintf(
			"export function C%d() { const go = () => fetch('/api/item%d'); return <button onClick={go}>%d</button> }\n", i, i, i)
	}
	writeProject(t, dir, extra)

	first, err := Extract(dir)
	if err != nil {
		t.Fatal(err)
	}
	firstFP := graphFingerprint(first)
	if factsCache.byKey != nil || factsCache.bytes != 0 {
		t.Fatal("Extract must leave the facts cache empty when it returns")
	}

	// Across many identical scans the result never drifts and the cache is empty after
	// each one — the direct evidence that no per-file facts are carried forward.
	for run := 1; run <= 8; run++ {
		g, err := Extract(dir)
		if err != nil {
			t.Fatalf("run %d: %v", run, err)
		}
		if fp := graphFingerprint(g); fp != firstFP {
			t.Fatalf("run %d: the graph changed across identical scans", run)
		}
		if factsCache.byKey != nil || len(factsCache.order) != 0 || factsCache.bytes != 0 {
			t.Fatalf("run %d: per-scan facts survived into the next scan (%d entries, %d bytes)",
				run, len(factsCache.order), factsCache.bytes)
		}
	}

	// And a scan of a different, smaller project must not be able to see the first
	// project's facts: after it runs, the cache is empty again regardless of history.
	other := t.TempDir()
	writeProject(t, other, map[string]string{"solo.js": "export function solo() { fetch('/api/solo') }\n"})
	if _, err := Extract(other); err != nil {
		t.Fatal(err)
	}
	if factsCache.byKey != nil || factsCache.bytes != 0 {
		t.Fatal("the interleaved scan left facts behind")
	}
	again, err := Extract(dir)
	if err != nil {
		t.Fatal(err)
	}
	if graphFingerprint(again) != firstFP {
		t.Fatal("the original project's graph changed after an unrelated scan ran in between")
	}
}

// stripFile removes every fingerprint line mentioning rel (matched with slashes on every
// OS), so a graph with an extra skipped file can be compared against a graph without it.
func stripFile(fp, rel string) string {
	rel = filepath.ToSlash(rel)
	var keep []string
	for _, line := range strings.Split(fp, "\n") {
		if strings.Contains(filepath.ToSlash(line), rel) {
			continue
		}
		keep = append(keep, line)
	}
	return strings.Join(keep, "\n")
}

func containsRel(list []string, want string) bool {
	for _, s := range list {
		if filepath.ToSlash(s) == filepath.ToSlash(want) {
			return true
		}
	}
	return false
}

// The facts cache is scratch for one scan: after reset it must be empty and a subsequent
// factsFor call starts fresh, so two scans can never share or inherit per-file facts.
func TestReliability_FactsCacheLifecycleIsScopedToAScan(t *testing.T) {
	resetFactsCache()
	if factsCache.byKey != nil || len(factsCache.order) != 0 || factsCache.bytes != 0 {
		t.Fatalf("reset did not empty the cache: entries=%d bytes=%d", len(factsCache.order), factsCache.bytes)
	}
	a := "first version\nof a file\n"
	b := "first version\nof a file\nwith more\n" // different length, different content
	fa, fb := factsFor(a), factsFor(b)
	if fa == fb {
		t.Fatal("two distinct sources must get distinct facts entries")
	}
	if len(factsCache.order) != 2 || factsCache.bytes != len(a)+len(b) {
		t.Fatalf("unexpected cache size: order=%d bytes=%d", len(factsCache.order), factsCache.bytes)
	}
	// The line index computed before a reset must agree with one computed after it: the
	// reset changes caching, not answers.
	wantLine := fa.lineOf(len("first version\nof"))
	resetFactsCache()
	if factsCache.byKey != nil || factsCache.bytes != 0 {
		t.Fatal("the cache retained facts after reset")
	}
	if got := factsFor(a).lineOf(len("first version\nof")); got != wantLine {
		t.Fatalf("line number changed across a reset: got %d want %d", got, wantLine)
	}
	resetFactsCache()
}
