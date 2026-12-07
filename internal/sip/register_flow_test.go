package sip

// register_flow_test.go covers the SendRegister registration state machine:
// provisional response draining, 401 digest retry (CSeq/Call-ID/transaction
// cleanup), timeout, context cancellation, Close interruption (including a
// Close racing the auth retry), and concurrent registrations with branch
// isolation. All peers are local UDP sockets on 127.0.0.1; no external network
// is used.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

const regFlowChallenge = `Digest realm="asterisk",nonce="nonce-flow-001",algorithm=MD5`

// regFlowServer is a scripted local UDP SIP server. A single receive loop reads
// datagrams in arrival order, records them, and invokes a user handle which may
// send zero or more responses (including provisional-then-final sequences).
type regFlowServer struct {
	t         *testing.T
	conn      *Conn
	stop      chan struct{}
	closeOnce sync.Once

	mu      sync.Mutex
	reqs    []*Message
	froms   []net.Addr
	packets int
}

func newRegFlowServer(t *testing.T) *regFlowServer {
	t.Helper()
	c, err := Listen("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen server: %v", err)
	}
	s := &regFlowServer{
		t:    t,
		conn: c,
		stop: make(chan struct{}),
	}
	t.Cleanup(s.Close)
	return s
}

func (s *regFlowServer) Addr() *net.UDPAddr {
	return s.conn.LocalAddr().(*net.UDPAddr)
}

func (s *regFlowServer) Close() {
	s.closeOnce.Do(func() { close(s.stop) })
	_ = s.conn.Close()
}

// snapshot returns a copy of the parsed requests received so far, in order.
func (s *regFlowServer) snapshot() []*Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Message, len(s.reqs))
	copy(out, s.reqs)
	return out
}

// packetCount returns the number of UDP datagrams received (SIP or otherwise).
func (s *regFlowServer) packetCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.packets
}

// waitPacketCount waits until at least want datagrams have been received.
func (s *regFlowServer) waitPacketCount(want int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if s.packetCount() >= want {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return s.packetCount() >= want
}

// serve starts the single receive loop. handle is called synchronously for each
// successfully parsed request with its zero-based arrival index; it may reply
// with any sequence of messages. Pass nil to only record traffic.
func (s *regFlowServer) serve(handle func(idx int, req *Message, addr net.Addr)) {
	go func() {
		idx := 0
		for {
			select {
			case <-s.stop:
				return
			default:
			}

			data, addr, err := s.conn.Receive(200 * time.Millisecond)
			if err != nil {
				select {
				case <-s.stop:
					return
				default:
					continue
				}
			}

			s.mu.Lock()
			s.packets++
			req, parseErr := Parse(data)
			if parseErr == nil {
				s.reqs = append(s.reqs, req)
				s.froms = append(s.froms, addr)
			}
			s.mu.Unlock()

			if parseErr != nil {
				continue
			}
			if handle != nil {
				handle(idx, req, addr)
			}
			idx++
		}
	}()
}

// respond sends a response to addr copying the dialog-matching headers from req
// (Via branch is the dispatch key). extra may carry headers such as
// WWW-Authenticate.
func (s *regFlowServer) respond(req *Message, addr net.Addr, code int, reason string, extra map[string]string) {
	m := &Message{StatusCode: code, Reason: reason}
	m.SetHeader("Via", req.Header("Via"))
	m.SetHeader("From", req.Header("From"))
	m.SetHeader("To", req.Header("To"))
	m.SetHeader("Call-ID", req.Header("Call-ID"))
	m.SetHeader("CSeq", req.Header("CSeq"))
	for k, v := range extra {
		m.SetHeader(k, v)
	}
	if err := s.conn.Send(m.Bytes(), addr); err != nil {
		s.t.Errorf("server send %d %s failed: %v", code, reason, err)
	}
}

// provisionalThenFinal sends one or more 1xx responses followed by a final one,
// spacing them by gap to exercise the drain loop.
func (s *regFlowServer) provisionalThenFinal(req *Message, addr net.Addr, provCodes []int, gap time.Duration, finalCode int, finalReason string, extra map[string]string) {
	for _, code := range provCodes {
		s.respond(req, addr, code, "Trying", nil)
		time.Sleep(gap)
	}
	s.respond(req, addr, finalCode, finalReason, extra)
}

// newRegFlowClient creates a Client pointed at srv and arranges cleanup.
func newRegFlowClient(t *testing.T, srv *regFlowServer, user string) *Client {
	t.Helper()
	c, err := NewClient(ClientConfig{
		LocalAddr:  "127.0.0.1:0",
		ServerAddr: srv.Addr(),
		Username:   user,
		Password:   "secret",
		Domain:     "pbx.local",
	})
	if err != nil {
		t.Fatalf("NewClient() error: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// waitRegisterResult runs SendRegister in a goroutine and returns the result
// channel.
func goRegFlowRegister(c *Client, ctx context.Context) <-chan regFlowResult {
	ch := make(chan regFlowResult, 1)
	go func() {
		code, reason, err := c.SendRegister(ctx)
		ch <- regFlowResult{code: code, reason: reason, err: err}
	}()
	return ch
}

type regFlowResult struct {
	code   int
	reason string
	err    error
}

func waitRegFlowResult(t *testing.T, ch <-chan regFlowResult, timeout time.Duration) regFlowResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(timeout):
		t.Fatal("SendRegister did not return within timeout")
		return regFlowResult{}
	}
}

// TestRegisterFlow_ProvisionalResponsesDrained verifies that 100 Trying
// responses before the final 200 are consumed and never returned as the result,
// and that the single transaction is cleaned up.
func TestRegisterFlow_ProvisionalResponsesDrained(t *testing.T) {
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		srv.provisionalThenFinal(req, addr, []int{100, 100}, 20*time.Millisecond, 200, "OK", nil)
	})

	r := waitRegFlowResult(t, goRegFlowRegister(c, context.Background()), 3*time.Second)
	if r.err != nil {
		t.Fatalf("SendRegister() error: %v", r.err)
	}
	if r.code != 200 || r.reason != "OK" {
		t.Fatalf("SendRegister() = (%d, %q), want (200, OK)", r.code, r.reason)
	}

	reqs := srv.snapshot()
	if len(reqs) != 1 {
		t.Fatalf("server received %d REGISTER requests, want exactly 1", len(reqs))
	}
	if n := c.tm.PendingCount(); n != 0 {
		t.Fatalf("pending transactions after success = %d (%v), want 0", n, c.tm.PendingBranches())
	}
}

// TestRegisterFlow_AuthRetryFullFlow exercises 100 Trying on both legs, a 401
// challenge on the first transaction and the authenticated retry on the second.
// It verifies CSeq strictly increases, Call-ID is shared, only the retry
// carries Authorization (with a correct digest), branches differ, and both
// transactions are removed from the pending table.
func TestRegisterFlow_AuthRetryFullFlow(t *testing.T) {
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		switch idx {
		case 0:
			// First transaction: provisional then 401 challenge.
			srv.provisionalThenFinal(req, addr, []int{100}, 20*time.Millisecond, 401, "Unauthorized",
				map[string]string{"WWW-Authenticate": regFlowChallenge})
		case 1:
			// Retry transaction: provisional then 200 OK.
			srv.provisionalThenFinal(req, addr, []int{100}, 20*time.Millisecond, 200, "OK", nil)
		default:
			t.Errorf("unexpected extra REGISTER request #%d", idx)
		}
	})

	r := waitRegFlowResult(t, goRegFlowRegister(c, context.Background()), 3*time.Second)
	if r.err != nil {
		t.Fatalf("SendRegister() error: %v", r.err)
	}
	if r.code != 200 || r.reason != "OK" {
		t.Fatalf("SendRegister() = (%d, %q), want (200, OK)", r.code, r.reason)
	}

	reqs := srv.snapshot()
	if len(reqs) != 2 {
		t.Fatalf("server received %d requests, want 2 (initial + retry)", len(reqs))
	}
	first, second := reqs[0], reqs[1]

	// The initial request must not carry credentials; the retry must.
	if first.Header("Authorization") != "" {
		t.Error("initial REGISTER unexpectedly carried Authorization")
	}
	auth := second.Header("Authorization")
	if auth == "" {
		t.Fatal("retry REGISTER missing Authorization header")
	}
	for _, want := range []string{
		`Digest `,
		`username="1001"`,
		`realm="asterisk"`,
		`nonce="nonce-flow-001"`,
		`uri="sip:pbx.local"`,
		`algorithm=MD5`,
	} {
		if !strings.Contains(auth, want) {
			t.Errorf("Authorization %q missing %q", auth, want)
		}
	}

	// The digest response must match the challenge/credentials/URI.
	ch, err := ParseChallenge(regFlowChallenge)
	if err != nil {
		t.Fatalf("ParseChallenge: %v", err)
	}
	wantResp := DigestResponse(ch, &Credentials{Username: "1001", Password: "secret"}, "REGISTER", "sip:pbx.local")
	if !strings.Contains(auth, `response="`+wantResp+`"`) {
		t.Errorf("Authorization digest mismatch:\n got: %s\nwant response=%s", auth, wantResp)
	}

	// Same Call-ID across the two requests.
	if cid1, cid2 := first.Header("Call-ID"), second.Header("Call-ID"); cid1 == "" || cid1 != cid2 {
		t.Errorf("Call-ID mismatch: first=%q second=%q", cid1, cid2)
	}

	// CSeq must be strictly larger on the retry and keep the REGISTER method.
	seq1, method1 := first.CSeq()
	seq2, method2 := second.CSeq()
	if method1 != "REGISTER" || method2 != "REGISTER" {
		t.Errorf("CSeq methods = %q, %q; want REGISTER", method1, method2)
	}
	if seq2 <= seq1 {
		t.Errorf("retry CSeq %d is not larger than first CSeq %d", seq2, seq1)
	}

	// Each leg is its own Via branch (transaction key).
	b1, b2 := first.ViaBranch(), second.ViaBranch()
	if b1 == "" || b2 == "" {
		t.Fatalf("missing Via branch: first=%q second=%q", b1, b2)
	}
	if b1 == b2 {
		t.Errorf("both requests share Via branch %q; expected distinct branches", b1)
	}
	if !strings.HasPrefix(b1, "z9hG4bK") || !strings.HasPrefix(b2, "z9hG4bK") {
		t.Errorf("branches missing RFC magic cookie: %q %q", b1, b2)
	}

	// Both transactions must be gone from the pending table.
	if n := c.tm.PendingCount(); n != 0 {
		t.Fatalf("pending transactions after auth retry = %d (%v), want 0", n, c.tm.PendingBranches())
	}
	if got := srv.packetCount(); got != 2 {
		t.Errorf("server datagram count = %d, want 2", got)
	}
}

// TestRegisterFlow_AuthRejectedFinal ensures a final failure on the authenticated
// retry (403) is returned as a deterministic result instead of hanging or
// retrying forever, and that no transaction remains.
func TestRegisterFlow_AuthRejectedFinal(t *testing.T) {
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		if idx == 0 {
			srv.respond(req, addr, 401, "Unauthorized", map[string]string{
				"WWW-Authenticate": regFlowChallenge,
			})
			return
		}
		srv.respond(req, addr, 403, "Forbidden", nil)
	})

	r := waitRegFlowResult(t, goRegFlowRegister(c, context.Background()), 3*time.Second)
	if r.err != nil {
		t.Fatalf("expected SIP-level result, got error: %v", r.err)
	}
	if r.code != 403 || r.reason != "Forbidden" {
		t.Fatalf("SendRegister() = (%d, %q), want (403, Forbidden)", r.code, r.reason)
	}
	if reqs := srv.snapshot(); len(reqs) != 2 {
		t.Fatalf("server received %d requests, want 2", len(reqs))
	}
	if n := c.tm.PendingCount(); n != 0 {
		t.Fatalf("pending transactions = %d (%v), want 0", n, c.tm.PendingBranches())
	}
}

// TestRegisterFlow_TimeoutNoResponse verifies that a deadline on the context
// aborts the wait with ErrTransactionTimeout and removes the transaction.
func TestRegisterFlow_TimeoutNoResponse(t *testing.T) {
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")
	srv.serve(nil) // record the request but never reply

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	start := time.Now()
	r := waitRegFlowResult(t, goRegFlowRegister(c, ctx), 3*time.Second)
	elapsed := time.Since(start)

	if r.err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	if !errors.Is(r.err, ErrTransactionTimeout) {
		t.Errorf("error = %v, want errors.Is(ErrTransactionTimeout)", r.err)
	}
	if r.code != 0 {
		t.Errorf("code = %d, want 0 on timeout", r.code)
	}
	if elapsed > 2*time.Second {
		t.Errorf("timeout took %v; expected prompt (~300ms)", elapsed)
	}
	if !srv.waitPacketCount(1, time.Second) {
		t.Error("server never received the REGISTER")
	}
	if n := c.tm.PendingCount(); n != 0 {
		t.Fatalf("pending transactions after timeout = %d (%v), want 0", n, c.tm.PendingBranches())
	}
}

// TestRegisterFlow_TimeoutDuringAuthRetry covers a server that challenges the
// first REGISTER but never answers the authenticated retry: the overall context
// deadline must end the call, both transactions must be cleaned up, and exactly
// two requests must have reached the server.
func TestRegisterFlow_TimeoutDuringAuthRetry(t *testing.T) {
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")
	retryReached := make(chan struct{}, 1)

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		if idx == 0 {
			srv.respond(req, addr, 401, "Unauthorized", map[string]string{
				"WWW-Authenticate": regFlowChallenge,
			})
			return
		}
		// Retry arrived; signal and then stay silent.
		select {
		case retryReached <- struct{}{}:
		default:
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()

	r := waitRegFlowResult(t, goRegFlowRegister(c, ctx), 3*time.Second)
	if !errors.Is(r.err, ErrTransactionTimeout) {
		t.Fatalf("error = %v, want ErrTransactionTimeout", r.err)
	}

	select {
	case <-retryReached:
	case <-time.After(2 * time.Second):
		t.Fatal("authenticated retry never reached the server")
	}
	if reqs := srv.snapshot(); len(reqs) != 2 {
		t.Errorf("server received %d requests, want 2", len(reqs))
	}
	if n := c.tm.PendingCount(); n != 0 {
		t.Fatalf("pending transactions after retry timeout = %d (%v), want 0", n, c.tm.PendingBranches())
	}
}

// TestRegisterFlow_ContextCancel verifies that cancelling the caller context
// interrupts a waiting registration with the context error and cleans up.
func TestRegisterFlow_ContextCancel(t *testing.T) {
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")
	gotRequest := make(chan struct{}, 1)

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		select {
		case gotRequest <- struct{}{}:
		default:
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	ch := goRegFlowRegister(c, ctx)

	select {
	case <-gotRequest:
	case <-time.After(2 * time.Second):
		t.Fatal("server never received REGISTER")
	}
	time.Sleep(100 * time.Millisecond)
	cancel()

	r := waitRegFlowResult(t, ch, 2*time.Second)
	if r.err == nil {
		t.Fatal("expected error after context cancel")
	}
	if !errors.Is(r.err, context.Canceled) {
		t.Errorf("error = %v, want context.Canceled", r.err)
	}
	if n := c.tm.PendingCount(); n != 0 {
		t.Fatalf("pending transactions after cancel = %d (%v), want 0", n, c.tm.PendingBranches())
	}
}

// TestRegisterFlow_CloseWhileWaiting verifies that Close interrupts a
// registration parked on a silent server promptly with ErrTransactionStopped,
// leaves no pending transaction, and causes no further datagrams to be sent.
func TestRegisterFlow_CloseWhileWaiting(t *testing.T) {
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")
	gotRequest := make(chan struct{}, 1)

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		select {
		case gotRequest <- struct{}{}:
		default:
		}
		// Intentionally no response.
	})

	ch := goRegFlowRegister(c, context.Background())

	select {
	case <-gotRequest:
	case <-time.After(2 * time.Second):
		t.Fatal("server never received REGISTER")
	}
	// Give the client time to park in the wait.
	time.Sleep(100 * time.Millisecond)

	closeStart := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("Close() error: %v", err)
	}

	r := waitRegFlowResult(t, ch, 2*time.Second)
	if r.err == nil {
		t.Fatal("SendRegister returned nil error after Close")
	}
	if !errors.Is(r.err, ErrTransactionStopped) {
		t.Errorf("error = %v, want ErrTransactionStopped", r.err)
	}
	if d := time.Since(closeStart); d > time.Second {
		t.Errorf("Close did not interrupt registration promptly: %v", d)
	}

	if n := c.tm.PendingCount(); n != 0 {
		t.Errorf("pending transactions after Close = %d (%v), want 0", n, c.tm.PendingBranches())
	}

	// The only datagram ever sent is the initial REGISTER; nothing may follow
	// Close (no retry, no keepalive).
	before := srv.packetCount()
	time.Sleep(300 * time.Millisecond)
	after := srv.packetCount()
	if after != before {
		t.Errorf("server received %d extra datagram(s) after Close (before=%d after=%d)", after-before, before, after)
	}
}

// TestRegisterFlow_CloseDuringAuthRetry closes the client while it is waiting
// for the 200 to the authenticated retry. The call must fail promptly, the
// server must have seen exactly the initial + retry requests, and no further
// datagram may reach the server after Close.
func TestRegisterFlow_CloseDuringAuthRetry(t *testing.T) {
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")
	retryReached := make(chan struct{}, 1)

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		if idx == 0 {
			srv.respond(req, addr, 401, "Unauthorized", map[string]string{
				"WWW-Authenticate": regFlowChallenge,
			})
			return
		}
		select {
		case retryReached <- struct{}{}:
		default:
		}
		// Hold the retry unanswered.
	})

	ch := goRegFlowRegister(c, context.Background())

	select {
	case <-retryReached:
	case <-time.After(2 * time.Second):
		t.Fatal("authenticated retry never reached the server")
	}
	if !srv.waitPacketCount(2, time.Second) {
		t.Fatalf("server packet count = %d, want 2", srv.packetCount())
	}
	time.Sleep(100 * time.Millisecond)

	closeStart := time.Now()
	if err := c.Close(); err != nil {
		t.Fatalf("Close() error: %v", err)
	}

	r := waitRegFlowResult(t, ch, 2*time.Second)
	if r.err == nil {
		t.Fatal("SendRegister returned nil error after Close during retry")
	}
	if !errors.Is(r.err, ErrTransactionStopped) {
		t.Errorf("error = %v, want ErrTransactionStopped", r.err)
	}
	if d := time.Since(closeStart); d > time.Second {
		t.Errorf("Close did not interrupt retry wait promptly: %v", d)
	}

	reqs := srv.snapshot()
	if len(reqs) != 2 {
		t.Fatalf("server saw %d requests, want 2", len(reqs))
	}
	if reqs[1].Header("Authorization") == "" {
		t.Error("the in-flight retry was expected to carry Authorization")
	}

	before := srv.packetCount()
	time.Sleep(300 * time.Millisecond)
	after := srv.packetCount()
	if after != before {
		t.Errorf("server received %d extra datagram(s) after Close (before=%d after=%d)", after-before, before, after)
	}
}

// TestRegisterFlow_ConcurrentSameClient runs several registrations concurrently
// through one Client/TransactionManager. Each server response carries the
// request's CSeq token in the reason phrase; every registration must receive
// its own final response (the full set of CSeq tokens), with no errors and no
// residual transactions.
func TestRegisterFlow_ConcurrentSameClient(t *testing.T) {
	const n = 6
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		seq, _ := req.CSeq()
		// Stagger replies so transactions overlap and responses arrive
		// interleaved.
		time.Sleep(time.Duration(idx%3) * 5 * time.Millisecond)
		srv.respond(req, addr, 200, fmt.Sprintf("OK-CSeq-%d", seq), nil)
	})

	var wg sync.WaitGroup
	results := make(chan regFlowResult, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, reason, err := c.SendRegister(context.Background())
			results <- regFlowResult{code: code, reason: reason, err: err}
		}()
	}
	wg.Wait()
	close(results)

	gotTokens := make(map[string]bool, n)
	for r := range results {
		if r.err != nil {
			t.Errorf("concurrent SendRegister() error: %v", r.err)
			continue
		}
		if r.code != 200 {
			t.Errorf("concurrent SendRegister() code = %d, want 200", r.code)
		}
		gotTokens[r.reason] = true
	}
	// buildRequest assigns CSeq 1..n atomically across the goroutines.
	for seq := 1; seq <= n; seq++ {
		token := fmt.Sprintf("OK-CSeq-%d", seq)
		if !gotTokens[token] {
			t.Errorf("no registration received its own response token %s; got %v", token, gotTokens)
		}
	}
	if len(gotTokens) != n {
		t.Errorf("expected %d distinct per-registration responses, got %d: %v", n, len(gotTokens), gotTokens)
	}
	if n := c.tm.PendingCount(); n != 0 {
		t.Fatalf("pending transactions after concurrent registrations = %d (%v), want 0", n, c.tm.PendingBranches())
	}
}

// TestRegisterFlow_ConcurrentClientsOneServer runs several independent clients
// against a single UDP server, each with a distinct username. The server echoes
// the username in the reason and replies to the sender address; each client must
// receive only its own result.
func TestRegisterFlow_ConcurrentClientsOneServer(t *testing.T) {
	const n = 5
	srv := newRegFlowServer(t)

	clients := make([]*Client, n)
	for i := 0; i < n; i++ {
		clients[i] = newRegFlowClient(t, srv, fmt.Sprintf("user-%d", i))
	}

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		to := req.Header("To") // <sip:user-k@pbx.local>
		user := strings.TrimPrefix(to, "<sip:")
		if at := strings.IndexByte(user, '@'); at >= 0 {
			user = user[:at]
		}
		srv.respond(req, addr, 200, "OK-"+user, nil)
	})

	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i, c := range clients {
		wg.Add(1)
		go func(i int, c *Client) {
			defer wg.Done()
			code, reason, err := c.SendRegister(context.Background())
			if err != nil {
				errCh <- fmt.Errorf("client %d: %w", i, err)
				return
			}
			want := fmt.Sprintf("OK-user-%d", i)
			if code != 200 || reason != want {
				errCh <- fmt.Errorf("client %d got code=%d reason=%q, want (200, %s)", i, code, reason, want)
			}
		}(i, c)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
}

// TestRegisterFlow_OneFailureIsolated makes one of three concurrent
// registrations hit a silent server request (dropped by the script) while the
// other two succeed. The failing call times out with ErrTransactionTimeout;
// the successful calls complete; the shared manager keeps no transactions.
func TestRegisterFlow_OneFailureIsolated(t *testing.T) {
	const n = 3
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		if idx == 0 {
			// Deliberately swallow the first request: its registration times
			// out. The remaining requests get normal 200 responses.
			return
		}
		srv.respond(req, addr, 200, "OK", nil)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	out := make(chan regFlowResult, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, reason, err := c.SendRegister(ctx)
			out <- regFlowResult{code: code, reason: reason, err: err}
		}()
	}
	wg.Wait()
	close(out)

	success, timeouts, other := 0, 0, 0
	for r := range out {
		switch {
		case r.err == nil && r.code == 200:
			success++
		case errors.Is(r.err, ErrTransactionTimeout):
			timeouts++
		default:
			other++
			t.Errorf("unexpected outcome: code=%d reason=%q err=%v", r.code, r.reason, r.err)
		}
	}
	if success != n-1 || timeouts != 1 || other != 0 {
		t.Fatalf("outcomes: success=%d timeout=%d other=%d; want success=%d timeout=1", success, timeouts, other, n-1)
	}
	if n := c.tm.PendingCount(); n != 0 {
		t.Fatalf("pending transactions after mixed outcomes = %d (%v), want 0", n, c.tm.PendingBranches())
	}
}

// TestRegisterFlow_TransactionBranchIsolation exercises the TransactionManager
// directly with many concurrent transactions whose responses are delayed and
// sent out of order; each caller must receive the response carrying its own
// Call-ID/CSeq, proving branch-based dispatch never crosses streams.
func TestRegisterFlow_TransactionBranchIsolation(t *testing.T) {
	const n = 12
	srv := newRegFlowServer(t)

	clientConn, err := Listen("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen client: %v", err)
	}
	defer clientConn.Close()
	tm := NewTransactionManager(clientConn)
	defer tm.Stop()

	srv.serve(func(idx int, req *Message, addr net.Addr) {
		// Reply from a separate goroutine with a deterministic, index-dependent
		// delay so responses are interleaved/out of order.
		go func() {
			time.Sleep(time.Duration((idx*13)%25) * time.Millisecond)
			srv.respond(req, addr, 200, "OK", nil)
		}()
	})

	var wg sync.WaitGroup
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("isolation-call-%d@regflow", i)
			req := &Message{Method: "REGISTER", RequestURI: "sip:pbx.local"}
			req.SetHeader("Call-ID", id)
			req.SetHeader("CSeq", fmt.Sprintf("%d REGISTER", i+1))

			resp, err := tm.Send(req, srv.Addr(), 3*time.Second)
			if err != nil {
				errCh <- fmt.Errorf("tx %d Send: %w", i, err)
				return
			}
			if got := resp.Header("Call-ID"); got != id {
				errCh <- fmt.Errorf("tx %d received foreign Call-ID %q (cross-talk)", i, got)
				return
			}
			seq, method := resp.CSeq()
			if seq != i+1 || method != "REGISTER" {
				errCh <- fmt.Errorf("tx %d received CSeq %d %q, want %d REGISTER", i, seq, method, i+1)
				return
			}
			tm.RemoveTx(req.ViaBranch())
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
	if n := tm.PendingCount(); n != 0 {
		t.Errorf("pending transactions after isolation test = %d (%v), want 0", n, tm.PendingBranches())
	}
}

// TestRegisterFlow_ConnSendAfterClose verifies the transport guard: sending on a
// closed Conn fails with ErrConnClosed instead of writing to a closed socket,
// and Close is idempotent.
func TestRegisterFlow_ConnSendAfterClose(t *testing.T) {
	c, err := Listen("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}
	if err := c.Send([]byte("REGISTER sip:flow SIP/2.0\r\n\r\n"), remote); !errors.Is(err, ErrConnClosed) {
		t.Fatalf("Send after Close error = %v, want ErrConnClosed", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close must be idempotent, got: %v", err)
	}
}

// TestRegisterFlow_ConnConcurrentSendClose hammers Send while Close runs; with
// -race it validates the Send/Close synchronization (no data race, no write to
// a closed descriptor).
func TestRegisterFlow_ConnConcurrentSendClose(t *testing.T) {
	c, err := Listen("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	remote := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_ = c.Send([]byte("REGISTER sip:flow SIP/2.0\r\n\r\n"), remote)
			}
		}()
	}
	time.Sleep(10 * time.Millisecond)
	_ = c.Close()
	wg.Wait()
}

// TestRegisterFlow_ClientCloseIdempotent verifies that closing a client more
// than once is safe and that registration after close fails with
// ErrTransactionStopped.
func TestRegisterFlow_ClientCloseIdempotent(t *testing.T) {
	srv := newRegFlowServer(t)
	c := newRegFlowClient(t, srv, "1001")

	if err := c.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close must be idempotent: %v", err)
	}
	r := waitRegFlowResult(t, goRegFlowRegister(c, context.Background()), time.Second)
	if !errors.Is(r.err, ErrTransactionStopped) {
		t.Fatalf("SendRegister after Close error = %v, want ErrTransactionStopped", r.err)
	}
}
