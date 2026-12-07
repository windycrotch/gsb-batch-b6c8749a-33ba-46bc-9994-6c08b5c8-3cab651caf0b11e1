package p2p

import (
	"context"
	"crypto/sha1"
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

func TestPieceManagerMarkDoneRestoresProgress(t *testing.T) {
	hashes := [][20]byte{{1}, {2}, {3}, {4}}
	pm, err := newPieceManager(4, 13, hashes)
	if err != nil {
		t.Fatal(err)
	}

	// Pieces 0 and 2 were verified on disk before the workers start.
	pm.markDone([]int{0, 2})

	progress := pm.progress(0, 0)
	if progress.PiecesDone != 2 {
		t.Errorf("PiecesDone = %d, want 2", progress.PiecesDone)
	}
	if progress.BytesDone != 8 {
		t.Errorf("BytesDone = %d, want 8", progress.BytesDone)
	}
	if pm.isDone() {
		t.Error("the torrent must not report done with pieces still missing")
	}

	has := newBitfield(4)
	has.setPiece(0)
	has.setPiece(1)
	has.setPiece(2)
	has.setPiece(3)

	// Already-done pieces are never handed out again.
	first, ok := pm.next(has)
	if !ok || first.index != 1 {
		t.Fatalf("next() = %v, %v; want the first pending piece 1", first, ok)
	}
	second, ok := pm.next(has)
	if !ok || second.index != 3 {
		t.Fatalf("next() = %v, %v; want piece 3", second, ok)
	}
	if _, ok := pm.next(has); ok {
		t.Error("all remaining pieces are in progress, nothing should be handed out")
	}

	// Restoring the same piece twice must not double-count it.
	pm.markDone([]int{0, 2})
	if got := pm.doneCount(); got != 2 {
		t.Errorf("doneCount after duplicate restore = %d, want 2", got)
	}
}

func TestPieceManagerFinishIsIdempotent(t *testing.T) {
	hashes := [][20]byte{{1}, {2}}
	pm, err := newPieceManager(4, 8, hashes)
	if err != nil {
		t.Fatal(err)
	}
	has := newBitfield(2)
	has.setPiece(0)
	has.setPiece(1)

	p, ok := pm.next(has)
	if !ok {
		t.Fatal("expected to claim a piece")
	}
	if !pm.finish(p) {
		t.Error("the first finish must report success")
	}
	if pm.finish(p) {
		t.Error("a second finish of the same piece must report false")
	}
	if pm.doneCount() != 1 {
		t.Errorf("doneCount = %d, want 1", pm.doneCount())
	}
	if pm.progress(0, 0).BytesDone != 4 {
		t.Errorf("BytesDone = %d, want 4", pm.progress(0, 0).BytesDone)
	}
}

func TestPieceManagerReleaseAfterDisconnect(t *testing.T) {
	hashes := [][20]byte{{1}, {2}, {3}}
	pm, err := newPieceManager(4, 10, hashes)
	if err != nil {
		t.Fatal(err)
	}
	has := newBitfield(3)
	has.setPiece(0)
	has.setPiece(1)
	has.setPiece(2)

	// A peer claims piece 0 and then its connection dies before finishing.
	p, ok := pm.next(has)
	if !ok || p.index != 0 {
		t.Fatalf("next() = %v, %v; want piece 0", p, ok)
	}
	if _, ok := pm.next(has); !ok {
		t.Fatal("expected to claim piece 1 as well")
	}

	pm.release(p)

	// Another peer must now be able to take the released piece over.
	again, ok := pm.next(has)
	if !ok || again.index != 0 {
		t.Fatalf("released piece was not reoffered: got %v, %v", again, ok)
	}
	if pm.doneCount() != 0 {
		t.Errorf("released piece was counted as done: %d", pm.doneCount())
	}

	// Releasing a piece that is already done must not undo it.
	pm.finish(again)
	pm.release(again)
	if pm.doneCount() != 1 {
		t.Errorf("releasing a done piece changed done count to %d", pm.doneCount())
	}
}

func TestLocalBitfieldReflectsRestoredPieces(t *testing.T) {
	hashes := [][20]byte{{1}, {2}, {3}}
	pm, err := newPieceManager(4, 10, hashes)
	if err != nil {
		t.Fatal(err)
	}
	pm.markDone([]int{0, 2})

	b := pm.localBitfield()
	for i, want := range []bool{true, false, true} {
		if b.hasPiece(i) != want {
			t.Errorf("localBitfield.hasPiece(%d) = %v, want %v", i, !want, want)
		}
	}
}

// flakyPeer serves one torrent but drops the connection the first time it is
// asked for a block, so the client has to requeue the piece it was fetching
// and take it over from a second, reliable peer.
type flakyPeer struct {
	listener net.Listener
	infoHash [20]byte
	data     []byte
	pieceLen int64
	failed   chan struct{}
}

func newFlakyPeer(t *testing.T, infoHash [20]byte, data []byte, pieceLen int64) *flakyPeer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &flakyPeer{
		listener: listener,
		infoHash: infoHash,
		data:     data,
		pieceLen: pieceLen,
		failed:   make(chan struct{}),
	}
	go p.serve()
	t.Cleanup(func() { listener.Close() })
	return p
}

func (p *flakyPeer) peer() Peer {
	addr := p.listener.Addr().(*net.TCPAddr)
	return Peer{IP: addr.IP, Port: uint16(addr.Port)}
}

func (p *flakyPeer) serve() {
	conn, err := p.listener.Accept()
	if err != nil {
		return
	}
	defer conn.Close()

	req := make([]byte, handshakeLen)
	if _, err := io.ReadFull(conn, req); err != nil {
		return
	}
	resp := make([]byte, handshakeLen)
	resp[0] = byte(len(protocolName))
	copy(resp[1:20], protocolName)
	copy(resp[28:48], p.infoHash[:])
	if _, err := conn.Write(resp); err != nil {
		return
	}

	pieceCount := int((int64(len(p.data)) + p.pieceLen - 1) / p.pieceLen)
	has := newBitfield(pieceCount)
	for i := 0; i < pieceCount; i++ {
		has.setPiece(i)
	}
	if err := writeMessage(conn, msgBitfield, has); err != nil {
		return
	}
	if err := writeMessage(conn, msgUnchoke, nil); err != nil {
		return
	}

	for {
		msg, err := readMessage(conn)
		if err != nil {
			return
		}
		if msg == nil || msg.ID != msgRequest {
			continue
		}

		// Die on the very first block request, whatever piece it belongs
		// to. The client must release that piece and finish it elsewhere.
		select {
		case <-p.failed:
		default:
			close(p.failed)
			conn.Close()
			return
		}

		index := binary.BigEndian.Uint32(msg.Payload[0:4])
		begin := binary.BigEndian.Uint32(msg.Payload[4:8])
		length := binary.BigEndian.Uint32(msg.Payload[8:12])
		start := int64(index)*p.pieceLen + int64(begin)
		block := p.data[start : start+int64(length)]

		payload := make([]byte, 8+len(block))
		binary.BigEndian.PutUint32(payload[0:4], index)
		binary.BigEndian.PutUint32(payload[4:8], begin)
		copy(payload[8:], block)
		if err := writeMessage(conn, msgPiece, payload); err != nil {
			return
		}
	}
}

func TestDownloadRequeuesPieceWhenPeerDisconnects(t *testing.T) {
	data := []byte("resilience test: a peer must not be able to stall a piece")
	const pieceLen = 16

	var hashes [][20]byte
	for offset := int64(0); offset < int64(len(data)); offset += pieceLen {
		end := offset + pieceLen
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		hashes = append(hashes, sha1.Sum(data[offset:end]))
	}

	infoHash := [20]byte{5, 5, 5, 5}
	flaky := newFlakyPeer(t, infoHash, data, pieceLen)
	reliable := newFakePeerWithOptions(t, infoHash, data, pieceLen, false)

	torrent := Torrent{
		Peers:       []Peer{flaky.peer(), reliable.peer()},
		InfoHash:    infoHash,
		PieceHashes: hashes,
		PieceLength: pieceLen,
		Length:      int64(len(data)),
	}

	out, err := os.CreateTemp(t.TempDir(), "downloaded")
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := torrent.Download(ctx, out, nil); err != nil {
		t.Fatalf("download failed after a peer dropped: %v", err)
	}

	select {
	case <-flaky.failed:
	case <-time.After(5 * time.Second):
		t.Fatal("the flaky peer never dropped the connection")
	}

	got, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(data) {
		t.Errorf("downloaded %q, want %q", got, data)
	}
}

func TestDownloadSkipsFullyRestoredTorrentWithoutPeers(t *testing.T) {
	data := []byte("nothing to fetch here")
	const pieceLen = 8
	var hashes [][20]byte
	for offset := int64(0); offset < int64(len(data)); offset += pieceLen {
		end := offset + pieceLen
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		hashes = append(hashes, sha1.Sum(data[offset:end]))
	}

	var done []int
	for i := range hashes {
		done = append(done, i)
	}

	var sawProgress bool
	var mu sync.Mutex
	torrent := Torrent{
		InfoHash:    [20]byte{7},
		PieceHashes: hashes,
		PieceLength: pieceLen,
		Length:      int64(len(data)),
		InitialDone: done,
	}
	err := torrent.Download(context.Background(), nil, func(p Progress) {
		mu.Lock()
		sawProgress = true
		mu.Unlock()
		if p.Percent() != 100 || p.BytesDone != int64(len(data)) {
			t.Errorf("resumed progress = %+v, want 100%% of %d bytes", p, len(data))
		}
	})
	if err != nil {
		t.Fatalf("a fully restored torrent should finish without peers: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !sawProgress {
		t.Error("the progress callback was not invoked on a restored torrent")
	}
}

func TestPieceDoneCallbackFiresOncePerPiece(t *testing.T) {
	data := []byte("callbacks fire once")
	const pieceLen = 8
	var hashes [][20]byte
	for offset := int64(0); offset < int64(len(data)); offset += pieceLen {
		end := offset + pieceLen
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		hashes = append(hashes, sha1.Sum(data[offset:end]))
	}

	infoHash := [20]byte{8}
	peer := newFakePeerWithOptions(t, infoHash, data, pieceLen, false)

	var mu sync.Mutex
	seen := map[int]int{}
	torrent := Torrent{
		Peers:       []Peer{peer.peer()},
		InfoHash:    infoHash,
		PieceHashes: hashes,
		PieceLength: pieceLen,
		Length:      int64(len(data)),
		OnPieceDone: func(index int) {
			mu.Lock()
			seen[index]++
			mu.Unlock()
		},
	}

	out, err := os.CreateTemp(t.TempDir(), "downloaded")
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := torrent.Download(ctx, out, nil); err != nil {
		t.Fatal(err)
	}

	if len(seen) != len(hashes) {
		t.Fatalf("callback fired for %d pieces, want %d", len(seen), len(hashes))
	}
	for index, count := range seen {
		if count != 1 {
			t.Errorf("callback for piece %d fired %d times, want 1", index, count)
		}
	}
}

// recordingWriter counts writes per piece offset so a test can prove that no
// piece region is ever written more than once, even with several peers.
type recordingWriter struct {
	mu      sync.Mutex
	writes  map[int64]int
	content map[int64][]byte
}

func newRecordingWriter() *recordingWriter {
	return &recordingWriter{writes: map[int64]int{}, content: map[int64][]byte{}}
}

func (w *recordingWriter) WriteAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writes[off]++
	w.content[off] = append([]byte(nil), p...)
	return len(p), nil
}

func TestNoPieceIsWrittenTwiceWithMultiplePeers(t *testing.T) {
	data := make([]byte, 80)
	for i := range data {
		data[i] = byte(i*7 + 1)
	}
	const pieceLen = 16
	var hashes [][20]byte
	for offset := int64(0); offset < int64(len(data)); offset += pieceLen {
		hashes = append(hashes, sha1.Sum(data[offset:offset+pieceLen]))
	}

	infoHash := [20]byte{6, 6}
	// Four identical peers all claim every piece; scheduling decides which
	// one serves each.
	peers := make([]Peer, 4)
	for i := range peers {
		peers[i] = newFakePeerWithOptions(t, infoHash, data, pieceLen, false).peer()
	}

	writer := newRecordingWriter()
	torrent := Torrent{
		Peers:       peers,
		InfoHash:    infoHash,
		PieceHashes: hashes,
		PieceLength: pieceLen,
		Length:      int64(len(data)),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := torrent.Download(ctx, writer, nil); err != nil {
		t.Fatal(err)
	}

	writer.mu.Lock()
	defer writer.mu.Unlock()
	if len(writer.writes) != len(hashes) {
		t.Fatalf("%d distinct piece regions written, want %d", len(writer.writes), len(hashes))
	}
	for off, count := range writer.writes {
		if count != 1 {
			t.Errorf("piece at offset %d was written %d times, want exactly 1", off, count)
		}
	}
	// Reassemble and confirm the shared output matches the payload exactly.
	got := make([]byte, len(data))
	for off, chunk := range writer.content {
		copy(got[off:], chunk)
	}
	if string(got) != string(data) {
		t.Error("assembled output does not match the downloaded data")
	}
}
