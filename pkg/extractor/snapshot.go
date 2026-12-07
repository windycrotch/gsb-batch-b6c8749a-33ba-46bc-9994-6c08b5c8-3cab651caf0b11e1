package extractor

import "os"

// fileSnapshot is the one immutable fact the scan holds about one walked file:
// its bytes as they were at the single read point. Every later pass (the
// project-wide JS info collection, the per-file scan, templates and schemas)
// reads these bytes, never the disk again. A file that changes on disk while a
// scan is running can therefore only be taken whole — the whole old content or
// the whole new content — never with its nodes from one version and its imports
// from another.
type fileSnapshot struct {
	entry fileEntry
	// raw is the file's bytes at snapshot time. nil means the file could not be
	// read (it vanished, its permissions deny reading, ...): such a file enters
	// g.Files like every walked file but contributes no findings at all.
	raw []byte
}

// snapshotFiles reads every walked file once, in parallel, and keeps the bytes
// in walk order. The reads run on several goroutines; the returned slice is
// indexed exactly like entries, so everything downstream stays in the order a
// purely sequential scan would have produced. A read error on one file marks
// only that file as unreadable — the other files' snapshots are unaffected and
// no partial bytes are retained.
func snapshotFiles(entries []fileEntry) []fileSnapshot {
	snaps := make([]fileSnapshot, len(entries))
	parallelOrdered(len(entries), func(i int) func() {
		raw, err := os.ReadFile(entries[i].path)
		if err != nil {
			return func() { snaps[i] = fileSnapshot{entry: entries[i]} }
		}
		// Store the bytes through the ordered emit so the write happens once, on
		// the calling goroutine, in walk order.
		return func() { snaps[i] = fileSnapshot{entry: entries[i], raw: raw} }
	}, func(_ int, apply func()) {
		if apply != nil {
			apply()
		}
	})
	return snaps
}

// readable reports whether the snapshot holds the file's full content.
func (s fileSnapshot) readable() bool { return s.raw != nil }

// text returns the snapshot's content as a string. Callers must only ask for
// the text of a readable snapshot.
func (s fileSnapshot) text() string { return string(s.raw) }
