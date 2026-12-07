// SPDX-License-Identifier: GPL-3.0-or-later

package packrelease

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
)

// HeaderReleaseID is the response header that echoes the generation id the
// response was served from. Clients and tests can use it to prove that list
// and download responses came from the same publication.
const HeaderReleaseID = "X-Pack-Release"

// Handler serves the SQLite pack list and download endpoints from one shared
// Store. Both handlers resolve the same immutable Release snapshot per
// request, so the list and download endpoints can never read different
// points of a refresh window.
type Handler struct {
	Store *Store
}

// NewHandler creates an HTTP handler backed by store.
func NewHandler(store *Store) *Handler {
	return &Handler{Store: store}
}

// List handles GET /packs/sqlite/list.
//
// It returns the sorted JSON array of .sqlite file names of the current
// release, matching the historical response contract. The X-Pack-Release
// header identifies the generation the list was derived from.
func (h *Handler) List(c *gin.Context) {
	rel := h.Store.Current()
	if rel == nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Could not read directory"})
		return
	}

	c.Header(HeaderReleaseID, rel.ID())
	// FileNames always returns a non-nil slice, so an empty release encodes
	// as [] rather than null.
	c.JSON(http.StatusOK, rel.FileNames())
}

// Download handles GET /packs/sqlite/<name>.sqlite.
//
// name must already be a validated base file name (the router layer performs
// traversal filtering). The file is opened from the immutable release
// generation and streamed from the open handle via http.ServeContent, which
// pins the response to that generation even if a switch happens while the
// bytes are still in flight.
func (h *Handler) Download(c *gin.Context, name string) {
	rel := h.Store.Current()
	if rel == nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "File not found"})
		return
	}

	file, info, err := rel.Open(name)
	if err != nil {
		switch {
		case errors.Is(err, ErrNotFound):
			c.JSON(http.StatusNotFound, gin.H{"error": "File not found"})
		case errors.Is(err, ErrInvalidName):
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid filename"})
		default:
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Could not read file"})
		}
		return
	}
	defer file.Close()

	c.Header(HeaderReleaseID, rel.ID())
	// Preserve the historical download headers.
	c.Header("Content-Description", "File Transfer")
	c.Header("Content-Transfer-Encoding", "binary")
	c.Header("Content-Disposition", fmt.Sprintf("attachment; filename=%q", name))
	c.Header("Content-Type", "application/x-sqlite3")

	// ServeContent streams the open file handle, supports Range requests and
	// sets Content-Length/Last-Modified. Because the handle belongs to the
	// pinned generation inode, a concurrent release switch cannot mix bytes
	// from another generation into this response.
	http.ServeContent(c.Writer, c.Request, name, info.ModTime(), file)
}
