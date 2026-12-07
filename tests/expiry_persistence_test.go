package test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoangNguyenDev3/kache/pubsub"
	"github.com/hoangNguyenDev3/kache/resp"
	"github.com/hoangNguyenDev3/kache/server"
	"github.com/hoangNguyenDev3/kache/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// freePort reserves an ephemeral port by briefly listening on it, then closes
// the listener and returns the address for a server to bind.
func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

// testServers bundles both entry points started against one store.
type testServers struct {
	store    *store.Store
	tcp      *server.TCPServer
	http     *server.HTTPServer
	tcpAddr  string
	httpBase string
}

// startTestServers starts a real TCP listener and a real HTTP listener backed
// by the given store. The returned helper is cleaned up automatically.
func startTestServers(t *testing.T, s *store.Store) *testServers {
	t.Helper()

	tcpAddr := freePort(t)
	ts := server.NewTCPServer(s, &server.Config{ClientTimeout: 30 * time.Second}, pubsub.New())
	require.NoError(t, ts.Start(tcpAddr))

	httpAddr := freePort(t)
	hs := server.NewHTTPServer(s, "")
	go func() {
		_ = hs.Start(httpAddr)
	}()

	srv := &testServers{
		store:    s,
		tcp:      ts,
		http:     hs,
		tcpAddr:  tcpAddr,
		httpBase: "http://" + httpAddr,
	}

	t.Cleanup(func() {
		_ = ts.Stop()
		_ = hs.Shutdown(t.Context())
	})

	// Wait for both listeners to be reachable.
	waitForListeners(t, tcpAddr, httpAddr)
	return srv
}

func waitForListeners(t *testing.T, tcpAddr, httpAddr string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", tcpAddr, 200*time.Millisecond)
		if err == nil {
			conn.Close()
			resp, err := http.Get("http://" + httpAddr + "/health")
			if err == nil {
				resp.Body.Close()
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("servers did not become reachable: tcp=%s http=%s", tcpAddr, httpAddr)
}

// tcpDo sends a command built from args over a fresh TCP connection.
func tcpDo(t *testing.T, addr string, args ...string) resp.Value {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	defer conn.Close()

	_, err = conn.Write(resp.FormatCommand(args))
	require.NoError(t, err)

	v, err := resp.Parse(bufio.NewReader(conn))
	require.NoError(t, err)
	return v
}

// httpJSON performs an HTTP request against baseURL and returns the status
// code plus the decoded JSON body.
func httpJSON(t *testing.T, method, url string, body any) (int, map[string]any) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(t, err)
		reader = bytes.NewBuffer(b)
	}
	req, err := http.NewRequest(method, url, reader)
	require.NoError(t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	var decoded map[string]any
	raw, _ := io.ReadAll(resp.Body)
	if len(raw) > 0 && strings.HasPrefix(strings.TrimSpace(string(raw)), "{") {
		_ = json.Unmarshal(raw, &decoded)
	}
	return resp.StatusCode, decoded
}

// TestExpiryConsistentAcrossProtocols verifies that an expired key behaves
// identically through TCP and HTTP: it is not found, TTL is -2, it disappears
// from KEYS, hash/list reads report absence, and INCR restarts at 1.
func TestExpiryConsistentAcrossProtocols(t *testing.T) {
	// Disable the background GC so this test exercises lazy expiry logic.
	s := store.New(&store.StoreConfig{GCInterval: -1})
	srv := startTestServers(t, s)

	// A plain string key, a hash, and a list, each with a short expiry.
	tcpDo(t, srv.tcpAddr, "SET", "str", "v1")
	tcpDo(t, srv.tcpAddr, "EXPIRE", "str", "1")

	tcpDo(t, srv.tcpAddr, "HSET", "h", "f", "hv")
	tcpDo(t, srv.tcpAddr, "EXPIRE", "h", "1")

	tcpDo(t, srv.tcpAddr, "RPUSH", "l", "a", "b")
	tcpDo(t, srv.tcpAddr, "EXPIRE", "l", "1")

	// A control key that never expires.
	tcpDo(t, srv.tcpAddr, "SET", "keeper", "kv")

	time.Sleep(1200 * time.Millisecond)

	// --- TCP side ---
	get := tcpDo(t, srv.tcpAddr, "GET", "str")
	assert.Equal(t, byte('$'), get.Type)
	assert.Equal(t, "", get.Str, "expired string must read as empty/absent")

	// HTTP GET must report the expired string as not found (before INCR).
	code, _ := httpJSON(t, http.MethodGet, srv.httpBase+"/v1/kv/str", nil)
	assert.Equal(t, http.StatusNotFound, code)

	ttl := tcpDo(t, srv.tcpAddr, "TTL", "str")
	assert.Equal(t, byte(':'), ttl.Type)
	assert.Equal(t, int64(-2), ttl.Int, "TTL of expired key must be -2")

	keys := tcpDo(t, srv.tcpAddr, "KEYS", "*")
	names := make([]string, 0, len(keys.Array))
	for _, v := range keys.Array {
		names = append(names, v.Str)
	}
	assert.NotContains(t, names, "str")
	assert.NotContains(t, names, "h")
	assert.NotContains(t, names, "l")
	assert.Contains(t, names, "keeper")

	// Expired key INCR must restart from 1, not continue any old value.
	incr := tcpDo(t, srv.tcpAddr, "INCR", "str")
	assert.Equal(t, byte(':'), incr.Type)
	assert.Equal(t, int64(1), incr.Int)

	// --- HTTP side ---
	// After INCR the key exists again with value 1, so GET returns the value.
	code, body := httpJSON(t, http.MethodGet, srv.httpBase+"/v1/kv/str", nil)
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, float64(1), body["value"])

	// An expired hash field must 404.
	code, _ = httpJSON(t, http.MethodGet, srv.httpBase+"/v1/hash/h/f", nil)
	assert.Equal(t, http.StatusNotFound, code)

	// An expired list must 404 for both length and range reads.
	code, _ = httpJSON(t, http.MethodGet, srv.httpBase+"/v1/list/l/len", nil)
	assert.Equal(t, http.StatusNotFound, code)
	code, _ = httpJSON(t, http.MethodGet, srv.httpBase+"/v1/list/l/range?start=0&stop=-1", nil)
	assert.Equal(t, http.StatusNotFound, code)

	// TCP hash/list reads must also look absent.
	hget := tcpDo(t, srv.tcpAddr, "HGET", "h", "f")
	assert.Equal(t, byte('$'), hget.Type)
	assert.Equal(t, "", hget.Str)
	hlen := tcpDo(t, srv.tcpAddr, "HLEN", "h")
	assert.Equal(t, byte(':'), hlen.Type)
	assert.Equal(t, int64(0), hlen.Int)
	llen := tcpDo(t, srv.tcpAddr, "LLEN", "l")
	assert.Equal(t, byte(':'), llen.Type)
	assert.Equal(t, int64(0), llen.Int)
	lrange := tcpDo(t, srv.tcpAddr, "LRANGE", "l", "0", "-1")
	assert.Equal(t, byte('*'), lrange.Type)
	assert.Equal(t, 0, len(lrange.Array))
}

// TestRDBExcludesExpiredAcrossRestart verifies RDB snapshots never contain
// expired keys and that a restored store does not resurrect them, while a
// still-live expiry is preserved.
func TestRDBExcludesExpiredAcrossRestart(t *testing.T) {
	tmp := t.TempDir()
	rdbPath := filepath.Join(tmp, "dump.rdb")

	s1 := store.New(&store.StoreConfig{GCInterval: -1})
	past := time.Now().Add(-time.Second)
	require.NoError(t, s1.Set("gone", "old", &past))
	require.NoError(t, s1.Set("live", "new", nil))
	future := time.Now().Add(time.Hour)
	require.NoError(t, s1.Set("timed", "tv", &future))

	require.NoError(t, s1.SaveRDB(rdbPath))
	s1.Stop()

	s2 := store.New(&store.StoreConfig{GCInterval: -1})
	require.NoError(t, s2.LoadRDB(rdbPath))

	_, err := s2.Get("gone")
	assert.Equal(t, store.ErrKeyNotFound, err, "expired key must not survive an RDB round trip")
	v, err := s2.Get("live")
	require.NoError(t, err)
	assert.Equal(t, "new", v)
	v, err = s2.Get("timed")
	require.NoError(t, err)
	assert.Equal(t, "tv", v)
	assert.False(t, s2.TTL("timed") <= 0, "future expiry should be preserved")
	s2.Stop()
}

// TestAOFRewriteExcludesExpiredAndPreservesConcurrentWrites drives real TCP
// traffic while an AOF rewrite runs and then replays the rewritten log in a
// fresh store, checking that buffered writes survive and expired keys do not.
func TestAOFRewriteExcludesExpiredAndPreservesConcurrentWrites(t *testing.T) {
	tmp := t.TempDir()
	aofPath := filepath.Join(tmp, "appendonly.aof")

	s := store.New(&store.StoreConfig{GCInterval: -1})
	require.NoError(t, s.EnableAOF(aofPath, store.FsyncAlways))

	past := time.Now().Add(-time.Second)
	require.NoError(t, s.Set("dead", "x", &past))

	srv := startTestServers(t, s)

	// Seed some steady-state data.
	for i := 0; i < 20; i++ {
		tcpDo(t, srv.tcpAddr, "SET", fmt.Sprintf("seed%d", i), fmt.Sprintf("s%d", i))
	}

	const writers = 4
	const perWriter = 60
	var wg sync.WaitGroup
	wg.Add(writers)

	rewriteErr := make(chan error, 3)
	go func() {
		// Rewrite repeatedly while traffic flows.
		for i := 0; i < 3; i++ {
			rewriteErr <- s.RewriteAOF()
		}
	}()

	for w := 0; w < writers; w++ {
		go func(id int) {
			defer wg.Done()
			// Reuse one connection per writer to keep the test fast.
			conn, err := net.Dial("tcp", srv.tcpAddr)
			if err != nil {
				return
			}
			defer conn.Close()
			reader := bufio.NewReader(conn)
			for j := 0; j < perWriter; j++ {
				key := fmt.Sprintf("w%d-%d", id, j)
				val := fmt.Sprintf("v%d-%d", id, j)
				_, _ = conn.Write(resp.FormatCommand([]string{"SET", key, val}))
				if _, err := resp.Parse(reader); err != nil {
					return
				}
			}
		}(w)
	}

	wg.Wait()
	for i := 0; i < 3; i++ {
		require.NoError(t, <-rewriteErr, "rewrite %d failed", i)
	}

	// A write issued after the rewrite must also be replayable.
	tcpDo(t, srv.tcpAddr, "SET", "after", "after-value")

	s.Stop()

	// Replay the rewritten log into a fresh store.
	s2 := store.New(&store.StoreConfig{GCInterval: -1})
	require.NoError(t, s2.LoadAOF(aofPath))

	_, err := s2.Get("dead")
	assert.Equal(t, store.ErrKeyNotFound, err, "expired key must be absent from the rewritten log")

	for w := 0; w < writers; w++ {
		for j := 0; j < perWriter; j++ {
			key := fmt.Sprintf("w%d-%d", w, j)
			val, err := s2.Get(key)
			require.NoError(t, err, "concurrent write %s lost during rewrite", key)
			assert.Equal(t, fmt.Sprintf("v%d-%d", w, j), val)
		}
	}
	for i := 0; i < 20; i++ {
		val, err := s2.Get(fmt.Sprintf("seed%d", i))
		require.NoError(t, err)
		assert.Equal(t, fmt.Sprintf("s%d", i), val)
	}
	v, err := s2.Get("after")
	require.NoError(t, err)
	assert.Equal(t, "after-value", v)
	s2.Stop()
}

// TestAOFRewriteFailureKeepsOldLog verifies that when the rewrite cannot
// produce its replacement file, the existing AOF remains intact and usable.
func TestAOFRewriteFailureKeepsOldLog(t *testing.T) {
	tmp := t.TempDir()
	aofPath := filepath.Join(tmp, "appendonly.aof")

	s := store.New(&store.StoreConfig{GCInterval: -1})
	require.NoError(t, s.EnableAOF(aofPath, store.FsyncAlways))

	require.NoError(t, s.Set("key", "value", nil))
	_, err := s.RPush("list", "a", "b")
	require.NoError(t, err)

	// Force the temp-file creation to fail by placing a directory at the
	// temporary path the rewrite will try to create.
	blocker := aofPath + ".tmp"
	require.NoError(t, os.Mkdir(blocker, 0o755))

	err = s.RewriteAOF()
	require.Error(t, err, "rewrite should fail when the temp file cannot be created")

	// The old log must still be usable: subsequent writes continue to be
	// logged and a fresh replay reconstructs both old and new data.
	require.NoError(t, s.Set("after", "still-writable", nil))
	s.Stop()

	s2 := store.New(&store.StoreConfig{GCInterval: -1})
	require.NoError(t, s2.LoadAOF(aofPath))

	v, err := s2.Get("key")
	require.NoError(t, err)
	assert.Equal(t, "value", v)

	vals, err := s2.LRange("list", 0, -1)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, vals)

	v, err = s2.Get("after")
	require.NoError(t, err)
	assert.Equal(t, "still-writable", v)
	s2.Stop()
}

// TestRDBConcurrentWithWrites verifies that taking an RDB snapshot while keys
// are being mutated in place (INCR) is race-free and produces a loadable file.
func TestRDBConcurrentWithWrites(t *testing.T) {
	tmp := t.TempDir()
	rdbPath := filepath.Join(tmp, "dump.rdb")

	s := store.New(&store.StoreConfig{GCInterval: -1})
	require.NoError(t, s.Set("counter", int64(0), nil))
	_, err := s.RPush("list", "a", "b", "c")
	require.NoError(t, err)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 5000; i++ {
			_, _ = s.Incr("counter")
		}
	}()

	for i := 0; i < 20; i++ {
		require.NoError(t, s.SaveRDB(rdbPath))
	}
	wg.Wait()

	s2 := store.New(&store.StoreConfig{GCInterval: -1})
	require.NoError(t, s2.LoadRDB(rdbPath))
	vals, err := s2.LRange("list", 0, -1)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c"}, vals)

	s.Stop()
	s2.Stop()
}

// TestStopIsIdempotent verifies repeated calls to Store.Stop and TCPServer.Stop
// do not panic.
func TestStopIsIdempotent(t *testing.T) {
	s := store.New(&store.StoreConfig{GCInterval: -1})
	assert.NotPanics(t, func() {
		s.Stop()
		s.Stop()
	})

	ts := server.NewTCPServer(s, &server.Config{}, pubsub.New())
	require.NoError(t, ts.Start(freePort(t)))
	assert.NotPanics(t, func() {
		_ = ts.Stop()
		_ = ts.Stop()
	})
}
