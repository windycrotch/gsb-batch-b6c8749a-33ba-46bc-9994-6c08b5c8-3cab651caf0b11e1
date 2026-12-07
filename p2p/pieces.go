package p2p

import (
	"fmt"
	"sync"
)

type piece struct {
	index  int
	hash   [20]byte
	length int64
}

type pieceStatus int

const (
	piecePending pieceStatus = iota
	pieceInProgress
	pieceDone
)

// pieceManager hands out pieces to workers and keeps track of what is left.
type pieceManager struct {
	mu        sync.Mutex
	pieces    []piece
	status    []pieceStatus
	done      int
	doneBytes int64
	totalSize int64
}

func newPieceManager(pieceLength, totalLength int64, hashes [][20]byte) (*pieceManager, error) {
	if pieceLength <= 0 {
		return nil, fmt.Errorf("invalid piece length %d", pieceLength)
	}
	if len(hashes) == 0 {
		return nil, fmt.Errorf("torrent has no pieces")
	}
	if totalLength <= pieceLength*int64(len(hashes)-1) || totalLength > pieceLength*int64(len(hashes)) {
		return nil, fmt.Errorf("torrent length %d does not match %d pieces of %d bytes", totalLength, len(hashes), pieceLength)
	}

	pieces := make([]piece, len(hashes))
	for i, hash := range hashes {
		length := pieceLength
		if i == len(hashes)-1 {
			length = totalLength - int64(i)*pieceLength
		}
		pieces[i] = piece{index: i, hash: hash, length: length}
	}

	return &pieceManager{
		pieces:    pieces,
		status:    make([]pieceStatus, len(pieces)),
		totalSize: totalLength,
	}, nil
}

// markDone marks pieces that were already verified on disk before the
// download started, so they are skipped and counted in the progress. The
// indexes are expected to come from a resume record that has just been
// re-checked against the piece hashes on disk.
func (pm *pieceManager) markDone(indexes []int) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	for _, i := range indexes {
		if i < 0 || i >= len(pm.pieces) || pm.status[i] == pieceDone {
			continue
		}
		pm.status[i] = pieceDone
		pm.done++
		pm.doneBytes += pm.pieces[i].length
	}
}

// localBitfield returns the pieces we already hold, ready to be sent to
// peers in a bitfield message instead of pretending to have nothing.
func (pm *pieceManager) localBitfield() bitfield {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	b := newBitfield(len(pm.pieces))
	for i := range pm.pieces {
		if pm.status[i] == pieceDone {
			b.setPiece(i)
		}
	}
	return b
}

// next claims the first piece this peer has that nobody is downloading yet.
func (pm *pieceManager) next(has bitfield) (piece, bool) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	for i := range pm.pieces {
		if pm.status[i] == piecePending && has.hasPiece(i) {
			pm.status[i] = pieceInProgress
			return pm.pieces[i], true
		}
	}
	return piece{}, false
}

// release puts a piece back in the queue after a failed download.
func (pm *pieceManager) release(p piece) {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	if pm.status[p.index] == pieceInProgress {
		pm.status[p.index] = piecePending
	}
}

// finish records a piece as downloaded. It returns true only for the worker
// that is the first to mark it, so two peers can never both count the same
// piece or trigger the resume callback twice.
func (pm *pieceManager) finish(p piece) bool {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	if pm.status[p.index] == pieceDone {
		return false
	}
	pm.status[p.index] = pieceDone
	pm.done++
	pm.doneBytes += p.length
	return true
}

// progress returns a snapshot of the download for the status line.
func (pm *pieceManager) progress(peers, peersTotal int) Progress {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	return Progress{
		BytesDone:   pm.doneBytes,
		BytesTotal:  pm.totalSize,
		PiecesDone:  pm.done,
		PiecesTotal: len(pm.pieces),
		Peers:       peers,
		PeersTotal:  peersTotal,
	}
}

func (pm *pieceManager) isDone() bool {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	return pm.done == len(pm.pieces)
}

func (pm *pieceManager) doneCount() int {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	return pm.done
}

func (pm *pieceManager) total() int {
	return len(pm.pieces)
}
