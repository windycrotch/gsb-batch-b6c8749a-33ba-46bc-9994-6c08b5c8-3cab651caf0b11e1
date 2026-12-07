package torrentfile

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/Moudjib16/BitTorrent-client-Go/p2p"
	"github.com/Moudjib16/BitTorrent-client-Go/tracker"
)

// DownloadToFile downloads the torrent and writes it to path. Torrents with
// more than one file need a directory, use DownloadToDir for those.
//
// The progress function, if it is not nil, is called about once a second with
// the state of the download.
func (t *TorrentFile) DownloadToFile(ctx context.Context, path string, progress func(p2p.Progress)) error {
	if len(t.Files) > 0 {
		return fmt.Errorf("this torrent has %d files, use DownloadToDir instead", len(t.Files))
	}
	return t.download(ctx, path, progress)
}

// DownloadToDir downloads the torrent into dir. Everything is written to a
// folder inside dir that is named after the torrent.
func (t *TorrentFile) DownloadToDir(ctx context.Context, dir string, progress func(p2p.Progress)) error {
	return t.download(ctx, filepath.Join(dir, t.Name), progress)
}

func (t *TorrentFile) download(ctx context.Context, path string, progress func(p2p.Progress)) error {
	peerID, err := randomPeerID()
	if err != nil {
		return err
	}

	// Open the output without truncating first, so data written by a previous
	// run survives long enough to be verified against the resume record.
	writer, cleanup, err := t.openOutput(path, false)
	if err != nil {
		return err
	}
	defer cleanup()

	verified, terminal, ok := t.loadVerified(path, writer)
	if !ok {
		// No trustworthy resume record (missing, corrupt, for another
		// torrent, or an output that cannot be read): start from zero and
		// discard anything left on disk.
		verified = nil
		if err := resetOutput(writer, t); err != nil {
			return err
		}
	}

	verifiedCount := len(verified)
	if terminal && verifiedCount == len(t.PieceHashes) {
		// The torrent was fully completed in a previous run and every byte
		// still matches its piece hash. Nothing must be downloaded again and
		// no tracker contact is needed.
		if progress != nil {
			progress(p2p.Progress{
				BytesDone:   t.Length,
				BytesTotal:  t.Length,
				PiecesDone:  verifiedCount,
				PiecesTotal: len(t.PieceHashes),
			})
		}
		return nil
	}

	// Only announce and contact peers for the bytes that are still missing.
	left := t.Length
	for _, i := range verified {
		left -= pieceLength(int64(i), t.PieceLength, t.Length)
	}
	response, err := tracker.Announce(ctx, t.Announce, t.InfoHash, peerID, Port, left)
	if err != nil {
		return fmt.Errorf("announce to tracker: %w", err)
	}
	if len(response.Peers) == 0 {
		return fmt.Errorf("the tracker did not give us any peers")
	}

	saver := newResumeSaver(path, t.InfoHash, len(t.PieceHashes), bitfieldFromPieces(verified, len(t.PieceHashes)))

	torrent := p2p.Torrent{
		Peers:       response.Peers,
		PeerID:      peerID,
		InfoHash:    t.InfoHash,
		PieceHashes: t.PieceHashes,
		PieceLength: t.PieceLength,
		Length:      t.Length,
		Name:        t.Name,
		InitialDone: verified,
		OnPieceDone: func(index int) {
			// Persisting failures must not kill workers: the piece is safely
			// on disk and will simply be re-verified on the next start.
			_ = saver.markPiece(index)
		},
	}
	if err := torrent.Download(ctx, writer, progress); err != nil {
		return err
	}
	return saver.markComplete()
}

// loadVerified returns the pieces that both the resume record and the bytes
// on disk agree are good. The boolean is false only when no record can be
// loaded at all (missing, corrupt or for another torrent), in which case the
// caller should reset the output and start a fresh download. Individual
// pieces that fail re-verification are simply absent from the result.
func (t *TorrentFile) loadVerified(path string, out io.ReaderAt) ([]int, bool, bool) {
	state, ok := loadResume(path, t.InfoHash, len(t.PieceHashes))
	if !ok {
		return nil, false, false
	}
	verified, terminal := verifyResume(out, state, t.PieceHashes, t.PieceLength, t.Length)
	return verified, terminal, true
}

// resetOutput truncates every output file back to zero and re-extends it to
// its declared length, wiping data left behind by an unrelated download.
func resetOutput(out readWriterAt, t *TorrentFile) error {
	type truncater interface {
		Truncate(size int64) error
	}

	if len(t.Files) == 0 {
		tr, ok := out.(truncater)
		if !ok {
			return fmt.Errorf("output does not support truncation")
		}
		if err := tr.Truncate(0); err != nil {
			return err
		}
		return tr.Truncate(t.Length)
	}

	w := out.(*multiFileWriter)
	for _, part := range w.parts {
		if err := part.file.Truncate(0); err != nil {
			return err
		}
		if err := part.file.Truncate(part.length); err != nil {
			return err
		}
	}
	return nil
}

// readWriterAt is the view of the output the download needs: workers write
// verified pieces at their offsets, resume verification reads them back.
// Both *os.File and *multiFileWriter implement it.
type readWriterAt interface {
	io.ReaderAt
	io.WriterAt
}

// openOutput creates the file or files we are going to write to. The
// returned writer takes the offset of every byte inside the torrent and can
// also be read back for resume verification. When truncate is true any
// existing content is discarded; otherwise the files are only extended to
// their full length so previously downloaded pieces stay on disk.
func (t *TorrentFile) openOutput(path string, truncate bool) (readWriterAt, func(), error) {
	flags := os.O_CREATE | os.O_RDWR
	if truncate {
		flags |= os.O_TRUNC
	}

	if len(t.Files) == 0 {
		file, err := os.OpenFile(path, flags, 0644)
		if err != nil {
			return nil, nil, err
		}
		// Reserve the space so we do not have to grow the file later.
		if err := file.Truncate(t.Length); err != nil {
			file.Close()
			return nil, nil, err
		}
		return file, func() { file.Close() }, nil
	}

	writer := &multiFileWriter{}
	cleanup := func() {
		for _, part := range writer.parts {
			part.file.Close()
		}
	}

	var offset int64
	for _, f := range t.Files {
		fullPath, err := safeJoin(path, f.Path)
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		if err := os.MkdirAll(filepath.Dir(fullPath), 0755); err != nil {
			cleanup()
			return nil, nil, err
		}

		file, err := os.OpenFile(fullPath, flags, 0644)
		if err != nil {
			cleanup()
			return nil, nil, err
		}
		if err := file.Truncate(f.Length); err != nil {
			file.Close()
			cleanup()
			return nil, nil, err
		}

		writer.parts = append(writer.parts, filePart{offset: offset, length: f.Length, file: file})
		offset += f.Length
	}
	return writer, cleanup, nil
}

func randomPeerID() ([20]byte, error) {
	var id [20]byte
	if _, err := rand.Read(id[:]); err != nil {
		return id, err
	}
	// The first eight bytes identify the client, the rest is random.
	copy(id[:8], "-GO0001-")
	return id, nil
}

// filePart is one file of a multi file torrent.
type filePart struct {
	offset int64 // where the file starts inside the torrent
	length int64
	file   *os.File
}

// multiFileWriter spreads the torrent data over several files.
type multiFileWriter struct {
	parts []filePart
}

func (w *multiFileWriter) WriteAt(p []byte, off int64) (int, error) {
	written := 0
	for len(p) > 0 {
		part := w.partAt(off + int64(written))
		if part == nil {
			return written, fmt.Errorf("no file for offset %d", off+int64(written))
		}

		start := off + int64(written)
		chunk := part.offset + part.length - start
		if chunk > int64(len(p)) {
			chunk = int64(len(p))
		}

		n, err := part.file.WriteAt(p[:chunk], start-part.offset)
		written += n
		if err != nil {
			return written, err
		}
		if n == 0 {
			return written, io.ErrShortWrite
		}
		p = p[n:]
	}
	return written, nil
}

// ReadAt mirrors WriteAt for resume verification, spanning the same file
// boundaries. A region that runs past the last file reports an error so a
// truncated download is detected instead of hashed as zeros.
func (w *multiFileWriter) ReadAt(p []byte, off int64) (int, error) {
	read := 0
	for len(p) > 0 {
		part := w.partAt(off + int64(read))
		if part == nil {
			return read, fmt.Errorf("no file for offset %d", off+int64(read))
		}

		start := off + int64(read)
		chunk := part.offset + part.length - start
		if chunk > int64(len(p)) {
			chunk = int64(len(p))
		}

		n, err := part.file.ReadAt(p[:chunk], start-part.offset)
		read += n
		if err != nil {
			return read, err
		}
		p = p[n:]
	}
	return read, nil
}

func (w *multiFileWriter) partAt(offset int64) *filePart {
	i := sort.Search(len(w.parts), func(i int) bool {
		return w.parts[i].offset > offset
	}) - 1
	if i < 0 {
		return nil
	}

	part := &w.parts[i]
	if offset >= part.offset+part.length {
		return nil
	}
	return part
}
