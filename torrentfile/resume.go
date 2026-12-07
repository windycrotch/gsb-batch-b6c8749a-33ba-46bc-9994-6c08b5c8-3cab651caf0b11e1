package torrentfile

import (
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// resumeVersion is bumped if the on-disk layout of the resume record ever
// changes in an incompatible way. An older record is then ignored and the
// torrent is downloaded from scratch.
const resumeVersion = 1

// resumeDirSuffix is added to the output path to hold the resume record.
// For a single-file torrent downloaded to .../fox.txt the record lives in
// .../fox.txt.resume/<infohash>.resume; for a multi-file torrent it lives
// inside a hidden folder next to the torrent directory.
const resumeDirSuffix = ".resume"

// resumeState is the persistent record of one download session. Only pieces
// that passed their SHA-1 check are ever recorded as done.
type resumeState struct {
	Version    int    `json:"version"`
	InfoHash   string `json:"info_hash"` // hex, binds the record to one torrent
	PieceCount int    `json:"piece_count"`
	Completed  []byte `json:"completed"` // bitfield, bit i set when piece i is done
	Complete   bool   `json:"complete"`  // terminal state: every piece verified
}

// resumePath returns the file that stores the resume record for the torrent
// identified by infoHash inside the download rooted at path.
func resumePath(path string, infoHash [20]byte) string {
	dir := path + resumeDirSuffix
	return filepath.Join(dir, hex.EncodeToString(infoHash[:])+".resume")
}

// loadResume reads the resume record. Any problem — missing file, malformed
// JSON, a record that belongs to another torrent or has the wrong shape —
// returns (nil, false) so the caller can safely start a fresh download
// instead of trusting stale state. It never returns a partial record.
func loadResume(path string, infoHash [20]byte, pieceCount int) (*resumeState, bool) {
	data, err := os.ReadFile(resumePath(path, infoHash))
	if err != nil {
		return nil, false
	}

	var state resumeState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, false
	}
	if state.Version != resumeVersion ||
		state.InfoHash != hex.EncodeToString(infoHash[:]) ||
		state.PieceCount != pieceCount ||
		len(state.Completed) != (pieceCount+7)/8 {
		return nil, false
	}
	return &state, true
}

func bitfieldFromPieces(indexes []int, pieceCount int) []byte {
	bits := make([]byte, (pieceCount+7)/8)
	for _, i := range indexes {
		if i >= 0 && i < pieceCount {
			bits[i/8] |= 1 << (7 - uint(i%8))
		}
	}
	return bits
}

func piecesFromBitfield(bits []byte, pieceCount int) []int {
	var indexes []int
	for i := 0; i < pieceCount; i++ {
		if bits[i/8]&(1<<(7-uint(i%8))) != 0 {
			indexes = append(indexes, i)
		}
	}
	return indexes
}

// resumeSaver serializes updates to the resume record. Every completed piece
// is flushed to disk as soon as it is verified, so a crash can only lose the
// pieces still in flight.
type resumeSaver struct {
	mu         sync.Mutex
	path       string
	state      resumeState
	pieceCount int
}

func newResumeSaver(path string, infoHash [20]byte, pieceCount int, done []byte) *resumeSaver {
	return &resumeSaver{
		path: resumePath(path, infoHash),
		state: resumeState{
			Version:    resumeVersion,
			InfoHash:   hex.EncodeToString(infoHash[:]),
			PieceCount: pieceCount,
			Completed:  append([]byte(nil), done...),
		},
		pieceCount: pieceCount,
	}
}

// markPiece records one verified piece and flushes the record.
func (s *resumeSaver) markPiece(index int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if index < 0 || index >= s.pieceCount {
		return fmt.Errorf("piece index %d out of range", index)
	}
	s.state.Completed[index/8] |= 1 << (7 - uint(index%8))
	return s.writeLocked()
}

// markComplete writes the terminal state. A later startup then skips the
// whole download after re-verifying the files, instead of fetching anything.
func (s *resumeSaver) markComplete() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.state.Complete = true
	return s.writeLocked()
}

// writeLocked atomically replaces the record: data goes to a temporary file
// in the same directory and is renamed over the old one, so a crash can
// never leave a half-written record behind. The caller must hold s.mu.
func (s *resumeSaver) writeLocked() error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create resume directory: %w", err)
	}

	data, err := json.Marshal(&s.state)
	if err != nil {
		return fmt.Errorf("encode resume state: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".resume-*.tmp")
	if err != nil {
		return fmt.Errorf("create resume file: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("write resume file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("sync resume file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close resume file: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("replace resume file: %w", err)
	}
	return nil
}

// pieceLength returns the length of piece i, including the shorter last one.
func pieceLength(i, pieceLength, totalLength int64) int64 {
	start := i * pieceLength
	length := pieceLength
	if remaining := totalLength - start; remaining < length {
		length = remaining
	}
	return length
}

// verifyResume checks every piece the resume record claims is done against
// both the actual bytes on disk and the torrent's SHA-1 piece hashes. A
// tampered, truncated or missing region simply fails verification and its
// piece is left out of the returned list, so one bad region can never
// discredit the pieces that are still intact — only trustworthy pieces are
// skipped, and every other piece is re-downloaded.
//
// It returns the verified piece indexes and whether the record had reached
// its terminal state.
func verifyResume(out io.ReaderAt, state *resumeState, hashes [][20]byte, pieceLen, totalLength int64) (verified []int, terminal bool) {
	terminal = state.Complete
	buf := make([]byte, pieceLen)
	for i, hash := range hashes {
		if state.Completed[i/8]&(1<<(7-uint(i%8))) == 0 {
			continue
		}

		length := pieceLength(int64(i), pieceLen, totalLength)
		offset := int64(i) * pieceLen
		// SectionReader makes the per-piece region behave like an ordinary
		// reader, so ReadFull surfaces a truncated file as an error instead
		// of silently hashing a short buffer. A failure here only discards
		// this single piece; the rest of the record is still usable.
		if _, err := io.ReadFull(io.NewSectionReader(out, offset, length), buf[:length]); err != nil {
			continue
		}
		if sha1.Sum(buf[:length]) == hash {
			verified = append(verified, i)
		}
	}
	return verified, terminal
}
