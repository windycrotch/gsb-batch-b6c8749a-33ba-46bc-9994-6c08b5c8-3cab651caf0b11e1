package extractor

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/LadsonDavid/Malveon/pkg/skipdirs"
)

// fileEntry is one file the walk visited, in walk order.
type fileEntry struct {
	path string // as walked (absolute or root-relative to the working directory)
	rel  string // relative to the root, in the OS form
	ext  string // lower-case extension
}

// walkFiles lists every file under root that is not in a skipped folder, in the order
// filepath.WalkDir visits them. With stopOnError a walk error ends the walk (what Extract
// always did); without it an unreadable folder is skipped (what collectJSInfo always did).
func walkFiles(root string, stopOnError bool) ([]fileEntry, error) {
	var out []fileEntry
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			if stopOnError {
				return err
			}
			return nil
		}
		if d.IsDir() {
			if path != root && (skipdirs.Names[d.Name()] || skipdirs.NestedRepo(path)) {
				return filepath.SkipDir
			}
			return nil
		}
		rel, relErr := filepath.Rel(root, path)
		if relErr != nil {
			rel = path
		}
		out = append(out, fileEntry{path: path, rel: rel, ext: strings.ToLower(filepath.Ext(path))})
		return nil
	})
	return out, err
}

// parallelOrdered runs work(i) for every i in [0, n) on a bounded pool of worker
// goroutines and gives each result to emit in index order, on the calling goroutine.
// Only a bounded number of files are ever in flight, so the memory held for results
// not yet merged stays small. Because emit sees the results in the same order a plain
// loop would, everything built from them is identical to the sequential run's,
// whatever the workers' timing or the machine's core count.
//
// A panic inside one file's work is contained: that file yields the zero value
// (for the extractor's closures, nil — "no findings to merge") and every other
// file is scanned normally. A panicking file therefore can never leave a half-built
// node or import, and one bad file can never bring a whole scan down.
func parallelOrdered[T any](n int, work func(i int) T, emit func(i int, r T)) {
	workers := runtime.GOMAXPROCS(0)
	if workers < 2 || n < 2 {
		for i := 0; i < n; i++ {
			emit(i, safeWork(work, i))
		}
		return
	}
	if workers > n {
		workers = n
	}

	// A ticket pairs an index with a buffered one-slot result channel. The buffer
	// is what keeps the pool deadlock-free: a worker always completes its file and
	// moves on even when the ordered consumer has not reclaimed that ticket yet,
	// so an in-flight ticket can never block the worker that another ticket is
	// waiting on. Tickets are created and reclaimed here in index order, which
	// fixes the emit sequence before any work runs; the jobs channel and its buffer
	// bound how many files are worked on at once.
	type ticket struct {
		i  int
		ch chan T
	}
	tickets := make([]ticket, n)
	for i := range tickets {
		tickets[i] = ticket{i: i, ch: make(chan T, 1)}
	}
	jobs := make(chan ticket, workers)
	var pool sync.WaitGroup
	for w := 0; w < workers; w++ {
		pool.Add(1)
		go func() {
			defer pool.Done()
			for j := range jobs {
				j.ch <- safeWork(work, j.i)
			}
		}()
	}
	for _, t := range tickets {
		jobs <- t
	}
	close(jobs)
	for i, t := range tickets {
		emit(i, <-t.ch)
	}
	pool.Wait()
}

// safeWork runs one index's work and converts a panic into the zero result, so a
// file that makes a parser panic is skipped wholesale instead of crashing the scan.
// It is used on every code path (sequential and pooled), which keeps a one-core run
// and a many-core run identical even in the presence of a panicking file.
func safeWork[T any](work func(i int) T, i int) (result T) {
	defer func() {
		if recover() != nil {
			var zero T
			result = zero
		}
	}()
	return work(i)
}
