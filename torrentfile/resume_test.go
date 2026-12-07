package torrentfile

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Moudjib16/BitTorrent-client-Go/p2p"
)

// resumeFixture bundles the pieces shared by the resume tests.
type resumeFixture struct {
	data     []byte
	pieceLen int64
	hashes   [][20]byte
	infoHash [20]byte
}

func newResumeFixture() resumeFixture {
	data := []byte("the quick brown fox jumps over the lazy dog and keeps going for resume testing")
	const pieceLen = 16
	var hashes [][20]byte
	for offset := int64(0); offset < int64(len(data)); offset += pieceLen {
		end := offset + pieceLen
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		hashes = append(hashes, sha1.Sum(data[offset:end]))
	}
	return resumeFixture{
		data:     data,
		pieceLen: pieceLen,
		hashes:   hashes,
		infoHash: [20]byte{9, 8, 7, 6},
	}
}

func (f resumeFixture) torrent(announce, name string) TorrentFile {
	return TorrentFile{
		Announce:    announce,
		InfoHash:    f.infoHash,
		PieceHashes: f.hashes,
		PieceLength: f.pieceLen,
		Length:      int64(len(f.data)),
		Name:        name,
	}
}

func (f resumeFixture) startTracker(t *testing.T, announceHits *int) *httptest.Server {
	t.Helper()
	port := startFakePeer(t, f.infoHash, f.data, f.pieceLen)
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if announceHits != nil {
			*announceHits++
		}
		compact := []byte{127, 0, 0, 1, byte(port >> 8), byte(port)}
		w.Write([]byte("d8:intervali1800e5:peers6:" + string(compact) + "e"))
	}))
}

// writeResumeState writes a resume record exactly the way the client would.
func writeResumeState(t *testing.T, output string, infoHash [20]byte, pieceCount int, done []int, complete bool) {
	t.Helper()
	saver := newResumeSaver(output, infoHash, pieceCount, bitfieldFromPieces(done, pieceCount))
	if complete {
		if err := saver.markComplete(); err != nil {
			t.Fatal(err)
		}
		return
	}
	for _, i := range done {
		if err := saver.markPiece(i); err != nil {
			t.Fatal(err)
		}
	}
}

func TestResumeSkipsVerifiedPiecesAndFetchesTheRest(t *testing.T) {
	f := newResumeFixture()
	var announceHits int
	tracker := f.startTracker(t, &announceHits)
	defer tracker.Close()

	output := filepath.Join(t.TempDir(), "fox.txt")
	torrent := f.torrent(tracker.URL, "fox.txt")

	// Simulate a previous run that completed pieces 0 and 1 and persisted
	// exactly those bytes at their torrent offsets.
	firstPieces := 2
	written := int64(firstPieces) * f.pieceLen
	if err := os.MkdirAll(filepath.Dir(output), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(output, f.data[:written], 0644); err != nil {
		t.Fatal(err)
	}
	writeResumeState(t, output, f.infoHash, len(f.hashes), []int{0, 1}, false)

	var firstProgress p2p.Progress
	var once sync.Once
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	err := torrent.DownloadToFile(ctx, output, func(p p2p.Progress) {
		once.Do(func() { firstProgress = p })
	})
	if err != nil {
		t.Fatal(err)
	}

	// The very first progress report must start from the restored bytes, not
	// from zero.
	if firstProgress.BytesDone != written {
		t.Errorf("first progress BytesDone = %d, want %d (resumed offset)", firstProgress.BytesDone, written)
	}
	if firstProgress.PiecesDone != firstPieces {
		t.Errorf("first progress PiecesDone = %d, want %d", firstProgress.PiecesDone, firstPieces)
	}

	assertFile(t, output, string(f.data))

	// A terminal record should now exist marking the torrent complete.
	state, ok := loadResume(output, f.infoHash, len(f.hashes))
	if !ok {
		t.Fatal("the resume record disappeared")
	}
	if !state.Complete {
		t.Error("the resume record was not marked complete after finishing")
	}
}

func TestResumeRestartingCompleteTorrentDoesNotRedownload(t *testing.T) {
	f := newResumeFixture()

	// A tracker that fails the test if the client announces at all.
	tracker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("a fully verified, complete torrent must not contact the tracker")
	}))
	defer tracker.Close()

	output := filepath.Join(t.TempDir(), "fox.txt")
	if err := os.WriteFile(output, f.data, 0644); err != nil {
		t.Fatal(err)
	}
	writeResumeState(t, output, f.infoHash, len(f.hashes), allIndexes(len(f.hashes)), true)

	var final p2p.Progress
	torrent := f.torrent(tracker.URL, "fox.txt")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := torrent.DownloadToFile(ctx, output, func(p p2p.Progress) { final = p }); err != nil {
		t.Fatal(err)
	}

	if final.Percent() != 100 || final.BytesDone != int64(len(f.data)) {
		t.Errorf("final progress = %+v, want 100%% without downloading", final)
	}
	assertFile(t, output, string(f.data))
}

func TestResumeRedownloadsTamperedPiece(t *testing.T) {
	f := newResumeFixture()
	var announceHits int
	tracker := f.startTracker(t, &announceHits)
	defer tracker.Close()

	output := filepath.Join(t.TempDir(), "fox.txt")
	// Piece 0 on disk is correct, but piece 1 has been corrupted while the
	// record still claims both are done.
	corrupt := make([]byte, len(f.data))
	copy(corrupt, f.data)
	corrupt[f.pieceLen] = 'X'
	if err := os.WriteFile(output, corrupt, 0644); err != nil {
		t.Fatal(err)
	}
	writeResumeState(t, output, f.infoHash, len(f.hashes), []int{0, 1}, false)

	torrent := f.torrent(tracker.URL, "fox.txt")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := torrent.DownloadToFile(ctx, output, nil); err != nil {
		t.Fatal(err)
	}

	assertFile(t, output, string(f.data))
	if announceHits == 0 {
		t.Error("a tampered piece must trigger a real download, but the tracker was never called")
	}

	state, ok := loadResume(output, f.infoHash, len(f.hashes))
	if !ok || !state.Complete {
		t.Error("the torrent did not end with a complete resume record")
	}
}

func TestResumeDetectsTruncatedFile(t *testing.T) {
	f := newResumeFixture()
	tracker := f.startTracker(t, nil)
	defer tracker.Close()

	output := filepath.Join(t.TempDir(), "fox.txt")
	// Only piece 0 is present even though the record claims pieces 0 and 1.
	if err := os.WriteFile(output, f.data[:f.pieceLen], 0644); err != nil {
		t.Fatal(err)
	}
	writeResumeState(t, output, f.infoHash, len(f.hashes), []int{0, 1}, false)

	torrent := f.torrent(tracker.URL, "fox.txt")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := torrent.DownloadToFile(ctx, output, nil); err != nil {
		t.Fatal(err)
	}
	assertFile(t, output, string(f.data))
}

func TestCorruptResumeRecordStartsFreshDownload(t *testing.T) {
	f := newResumeFixture()
	tracker := f.startTracker(t, nil)
	defer tracker.Close()

	output := filepath.Join(t.TempDir(), "fox.txt")
	// Garbage data on disk plus a garbage record: nothing can be trusted.
	if err := os.WriteFile(output, []byte("totally unrelated old content!!!"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(resumePath(output, f.infoHash)), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(resumePath(output, f.infoHash), []byte("{not valid json"), 0644); err != nil {
		t.Fatal(err)
	}

	torrent := f.torrent(tracker.URL, "fox.txt")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := torrent.DownloadToFile(ctx, output, nil); err != nil {
		t.Fatalf("a corrupt record must degrade to a fresh download, got %v", err)
	}
	assertFile(t, output, string(f.data))
}

func TestResumeRecordForAnotherTorrentIsIgnored(t *testing.T) {
	f := newResumeFixture()
	tracker := f.startTracker(t, nil)
	defer tracker.Close()

	output := filepath.Join(t.TempDir(), "fox.txt")
	if err := os.WriteFile(output, f.data, 0644); err != nil {
		t.Fatal(err)
	}

	// A record carrying a different info hash must never be trusted.
	otherHash := [20]byte{0xde, 0xad}
	writeResumeState(t, output, otherHash, len(f.hashes), allIndexes(len(f.hashes)), true)

	torrent := f.torrent(tracker.URL, "fox.txt")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := torrent.DownloadToFile(ctx, output, nil); err != nil {
		t.Fatal(err)
	}
	assertFile(t, output, string(f.data))

	// The right record now exists and the foreign one was left untouched.
	if _, ok := loadResume(output, f.infoHash, len(f.hashes)); !ok {
		t.Error("no resume record was created for the actual torrent")
	}
	if _, ok := loadResume(output, otherHash, len(f.hashes)); !ok {
		t.Error("the foreign resume record should not have been deleted")
	}
}

func TestResumeRecordWithWrongPieceCountIsRejected(t *testing.T) {
	f := newResumeFixture()

	dir := t.TempDir()
	output := filepath.Join(dir, "fox.txt")
	if err := os.WriteFile(output, f.data, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(resumePath(output, f.infoHash)), 0755); err != nil {
		t.Fatal(err)
	}

	bad := resumeState{
		Version:    resumeVersion,
		InfoHash:   hex.EncodeToString(f.infoHash[:]),
		PieceCount: len(f.hashes) + 7,
		Completed:  make([]byte, (len(f.hashes)+7+7)/8),
	}
	raw, err := json.Marshal(&bad)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(resumePath(output, f.infoHash), raw, 0644); err != nil {
		t.Fatal(err)
	}

	if _, ok := loadResume(output, f.infoHash, len(f.hashes)); ok {
		t.Error("a record with a mismatched piece count must be rejected")
	}
}

func TestMultiFileResumeSkipsVerifiedPieces(t *testing.T) {
	f := newResumeFixture()
	tracker := f.startTracker(t, nil)
	defer tracker.Close()

	// The split is deliberately not aligned to a piece boundary so resume
	// verification has to read across two files for one piece.
	torrent := TorrentFile{
		Announce:    tracker.URL,
		InfoHash:    f.infoHash,
		PieceHashes: f.hashes,
		PieceLength: f.pieceLen,
		Length:      int64(len(f.data)),
		Name:        "release",
		Files: []File{
			{Path: []string{"a.bin"}, Length: 20},
			{Path: []string{"sub", "b.bin"}, Length: int64(len(f.data)) - 20},
		},
	}

	root := t.TempDir()

	// First run: complete the whole download.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	if err := torrent.DownloadToDir(ctx, root, nil); err != nil {
		cancel()
		t.Fatal(err)
	}
	cancel()

	output := filepath.Join(root, "release")
	state, ok := loadResume(output, f.infoHash, len(f.hashes))
	if !ok || !state.Complete {
		t.Fatal("the first run did not leave a complete resume record")
	}

	// Corrupt one byte in the second file, then resume. The piece covering
	// that offset must fail verification and be re-fetched across the file
	// boundary.
	secondFile := filepath.Join(output, "sub", "b.bin")
	raw, err := os.ReadFile(secondFile)
	if err != nil {
		t.Fatal(err)
	}
	raw[0] ^= 0xff
	if err := os.WriteFile(secondFile, raw, 0644); err != nil {
		t.Fatal(err)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel2()
	if err := torrent.DownloadToDir(ctx2, root, nil); err != nil {
		t.Fatal(err)
	}

	assertFile(t, filepath.Join(output, "a.bin"), string(f.data[:20]))
	assertFile(t, filepath.Join(output, "sub", "b.bin"), string(f.data[20:]))
}

func allIndexes(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func TestBitfieldRoundTrip(t *testing.T) {
	indexes := []int{0, 3, 7, 8, 15}
	const count = 17
	bits := bitfieldFromPieces(indexes, count)
	got := piecesFromBitfield(bits, count)
	if len(got) != len(indexes) {
		t.Fatalf("round trip gave %d pieces, want %d", len(got), len(indexes))
	}
	for i, want := range indexes {
		if got[i] != want {
			t.Errorf("piece %d = %d, want %d", i, got[i], want)
		}
	}
	// Trailing padding bits must not be reported as pieces.
	if len(piecesFromBitfield(bits, count)) != len(indexes) {
		t.Error("padding bits leaked into the piece list")
	}
}

func TestLoadResumeRejectsEveryKindOfBadRecord(t *testing.T) {
	infoHash := [20]byte{1, 2, 3}
	const count = 10
	output := filepath.Join(t.TempDir(), "x.bin")

	write := func(raw []byte) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(resumePath(output, infoHash)), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(resumePath(output, infoHash), raw, 0644); err != nil {
			t.Fatal(err)
		}
	}

	// Missing file.
	if _, ok := loadResume(output, infoHash, count); ok {
		t.Error("a missing record must not be accepted")
	}

	// Malformed JSON.
	write([]byte("{broken"))
	if _, ok := loadResume(output, infoHash, count); ok {
		t.Error("malformed JSON must not be accepted")
	}

	// Unsupported version.
	badVersion := resumeState{Version: resumeVersion + 99, InfoHash: hex.EncodeToString(infoHash[:]), PieceCount: count, Completed: make([]byte, (count+7)/8)}
	raw, _ := json.Marshal(&badVersion)
	write(raw)
	if _, ok := loadResume(output, infoHash, count); ok {
		t.Error("a record with an unknown version must be rejected")
	}

	// Wrong info hash.
	writeResumeState(t, output, [20]byte{9, 9}, count, nil, false)
	if _, ok := loadResume(output, infoHash, count); ok {
		t.Error("a record for another torrent must be rejected")
	}

	// A valid record is accepted once written for the right torrent.
	writeResumeState(t, output, infoHash, count, []int{1, 2}, false)
	state, ok := loadResume(output, infoHash, count)
	if !ok {
		t.Fatal("a well-formed record for this torrent was rejected")
	}
	if got := piecesFromBitfield(state.Completed, count); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Errorf("recovered pieces = %v, want [1 2]", got)
	}
}

func TestResumeSaverWritesTerminalState(t *testing.T) {
	infoHash := [20]byte{4}
	const count = 4
	output := filepath.Join(t.TempDir(), "y.bin")
	saver := newResumeSaver(output, infoHash, count, bitfieldFromPieces(nil, count))

	for _, i := range []int{0, 1, 2, 3} {
		if err := saver.markPiece(i); err != nil {
			t.Fatal(err)
		}
	}
	// Before completion the record exists but is not terminal.
	if state, ok := loadResume(output, infoHash, count); !ok || state.Complete {
		t.Fatal("intermediate record should exist and not be terminal")
	}
	if err := saver.markComplete(); err != nil {
		t.Fatal(err)
	}
	state, ok := loadResume(output, infoHash, count)
	if !ok || !state.Complete {
		t.Fatal("the record was not marked terminal")
	}
	if len(piecesFromBitfield(state.Completed, count)) != count {
		t.Error("the terminal record lost piece state")
	}
}

// TestInterruptedDownloadResumes models a Ctrl+C: the first run is cancelled
// mid-download (the process dying with it), then a second run against the
// same directory must keep the verified pieces and finish the rest.
func TestInterruptedDownloadResumes(t *testing.T) {
	// A larger payload spread over many pieces so a fast loopback peer still
	// has work in flight when the context is cancelled.
	const size = 256 * 1024
	const pieceLen = 16 * 1024
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i % 251)
	}
	var hashes [][20]byte
	for offset := int64(0); offset < size; offset += pieceLen {
		hashes = append(hashes, sha1.Sum(data[offset:offset+pieceLen]))
	}
	infoHash := [20]byte{3, 3, 3, 3}
	port := startFakePeer(t, infoHash, data, pieceLen)
	tracker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		compact := []byte{127, 0, 0, 1, byte(port >> 8), byte(port)}
		w.Write([]byte("d8:intervali1800e5:peers6:" + string(compact) + "e"))
	}))
	defer tracker.Close()

	output := filepath.Join(t.TempDir(), "big.bin")
	torrent := TorrentFile{
		Announce:    tracker.URL,
		InfoHash:    infoHash,
		PieceHashes: hashes,
		PieceLength: pieceLen,
		Length:      size,
		Name:        "big.bin",
	}

	// First run: cancel almost immediately, while pieces are downloading.
	ctx1, cancel1 := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- torrent.DownloadToFile(ctx1, output, nil) }()
	time.Sleep(40 * time.Millisecond)
	cancel1()
	<-done

	state, ok := loadResume(output, infoHash, len(hashes))
	if !ok {
		t.Fatal("no resume record was persisted during the interrupted run")
	}
	if state.Complete {
		t.Fatal("the download reported complete despite being cancelled immediately")
	}
	if len(piecesFromBitfield(state.Completed, len(hashes))) == 0 {
		t.Fatal("no verified piece was persisted before the interruption")
	}

	// Second run with a fresh context resumes from the persisted state.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel2()
	var firstProgress p2p.Progress
	var once sync.Once
	if err := torrent.DownloadToFile(ctx2, output, func(p p2p.Progress) {
		once.Do(func() { firstProgress = p })
	}); err != nil {
		t.Fatal(err)
	}

	got, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(data) {
		t.Error("the resumed file does not match the full payload")
	}
	if firstProgress.BytesDone <= 0 {
		t.Error("the resumed run reported progress starting from zero")
	}
	final, ok := loadResume(output, infoHash, len(hashes))
	if !ok || !final.Complete {
		t.Error("the resumed download did not leave a complete record")
	}
}
