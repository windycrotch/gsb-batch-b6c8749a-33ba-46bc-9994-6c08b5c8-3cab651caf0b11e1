package sip

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// ClientConfig holds the configuration for a SIP client.
type ClientConfig struct {
	LocalAddr  string       // local bind address (e.g. "0.0.0.0:0")
	ServerAddr *net.UDPAddr // SIP server address
	Username   string
	Password   string
	Domain     string // SIP domain (e.g. "pbx.local")
}

// Client is a SIP UA client that can send REGISTER and other requests,
// and receive incoming requests (INVITE, BYE, etc.).
type Client struct {
	conn   *Conn
	tm     *TransactionManager
	cfg    ClientConfig
	cseq   atomic.Int64
	callID string // persistent Call-ID for REGISTER

	mu         sync.Mutex
	onIncoming func(*Message)
	branch     string // last transaction branch (for ReadResponse)
	closed     bool
}

// NewClient creates a new SIP client, binding to LocalAddr.
func NewClient(cfg ClientConfig) (*Client, error) {
	conn, err := Listen("udp", cfg.LocalAddr)
	if err != nil {
		return nil, err
	}
	tm := NewTransactionManager(conn)
	c := &Client{
		conn:   conn,
		tm:     tm,
		cfg:    cfg,
		callID: generateBranch(), // reuse random generator for a unique Call-ID
	}
	c.cseq.Store(0)
	return c, nil
}

// LocalAddr returns the local address the client is bound to.
func (c *Client) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

// Close shuts down the client.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.tm.Stop()
	return c.conn.Close()
}

// OnIncoming registers a callback for incoming SIP requests.
// The callback receives the parsed request message.
func (c *Client) OnIncoming(fn func(*Message)) {
	c.mu.Lock()
	c.onIncoming = fn
	c.mu.Unlock()
	c.tm.OnRequest(func(msg *Message, addr net.Addr) {
		c.mu.Lock()
		cb := c.onIncoming
		c.mu.Unlock()
		if cb != nil {
			cb(msg)
		}
	})
}

// registerTimeout bounds a single SendRegister call when ctx carries no
// deadline. It covers the initial REGISTER and the authenticated retry.
// A deadline already present on ctx always wins (WithTimeout only shortens).
const registerTimeout = 5 * time.Second

// maxAuthRetries is the number of 401 challenge retries performed.
const maxAuthRetries = 1

// SendRegister sends a REGISTER request and drives the full registration
// exchange to a deterministic result.
//
//   - Provisional responses (1xx, e.g. 100 Trying) are consumed while waiting
//     for the final response; they are never returned as the registration
//     result.
//   - A 401 challenge triggers exactly one authenticated retry. The retry is a
//     new transaction with a fresh Via branch and a strictly larger CSeq, but
//     reuses the client's persistent Call-ID, so both requests belong to the
//     same registration.
//   - Every transaction created by the call (initial and retry) is removed from
//     the transaction manager's pending table as soon as its final response is
//     processed; deferred cleanup covers every error path as well, so no
//     transaction is left behind.
//   - Timeout (ctx deadline) and Client.Close interrupt the wait and return an
//     error promptly. Close also guarantees no further request is written to
//     the closed connection.
//
// It returns the final response status code and reason. When the 401 challenge
// header cannot be parsed, the raw WWW-Authenticate value is returned as the
// second result (historical behavior). A non-nil error indicates a transport,
// timeout, cancellation or shutdown failure.
func (c *Client) SendRegister(ctx context.Context) (int, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, "", ErrTransactionStopped
	}
	c.mu.Unlock()

	// Bound the whole exchange even when the caller supplied a context without
	// a deadline; a caller deadline or cancellation is always respected.
	regCtx, cancel := context.WithTimeout(ctx, registerTimeout)
	defer cancel()

	requestURI := "sip:" + c.cfg.Domain
	creds := &Credentials{
		Username: c.cfg.Username,
		Password: c.cfg.Password,
	}

	var challenge *Challenge
	// branches tracks every transaction this call created so the pending table
	// is cleaned up on every return path.
	branches := make([]string, 0, 2)
	defer func() {
		for _, branch := range branches {
			c.tm.RemoveTx(branch)
		}
	}()

	// attempt 0 sends the initial REGISTER without credentials.
	// attempt 1 sends the retry carrying the Authorization header from 401.
	for attempt := 0; attempt <= maxAuthRetries; attempt++ {
		var extra map[string]string
		if challenge != nil {
			authVal := BuildAuthorization(challenge, creds, "REGISTER", requestURI)
			extra = map[string]string{"Authorization": authVal}
		}

		req := c.buildRequest("REGISTER", requestURI, extra)

		resp, branch, err := c.tm.SendFinal(regCtx, req, c.cfg.ServerAddr)
		if err != nil {
			return 0, "", normalizeRegisterError(err)
		}
		branches = append(branches, branch)

		// This transaction has reached a final response; remove it from the
		// pending table immediately. The deferred removal is a no-op backup.
		c.tm.RemoveTx(branch)

		if resp.StatusCode == 401 && challenge == nil {
			authHdr := resp.Header("WWW-Authenticate")
			ch, parseErr := ParseChallenge(authHdr)
			if parseErr != nil {
				// Preserve the historical behavior: surface the challenge header
				// to the caller instead of attempting an unauthenticated retry.
				return resp.StatusCode, authHdr, nil
			}
			challenge = ch
			// Loop again: buildRequest increments the CSeq atomically and always
			// uses c.callID, so the retry has a larger CSeq and the same Call-ID.
			continue
		}

		return resp.StatusCode, resp.Reason, nil
	}

	// Unreachable: the loop returns on every final response or error.
	return 0, "", errors.New("sip: registration exchange exhausted without a final result")
}

// normalizeRegisterError maps wait/transport errors into the registration
// contract: a context deadline is reported as the transaction timeout sentinel
// (so callers can compare with == or errors.Is against ErrTransactionTimeout).
// Shutdown and cancellation errors are passed through unchanged.
func normalizeRegisterError(err error) error {
	if errors.Is(err, ErrTransactionStopped) || errors.Is(err, ErrTransactionTimeout) {
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return ErrTransactionTimeout
	}
	return err
}

// SendKeepalive sends a CRLF NAT keepalive packet to the server.
func (c *Client) SendKeepalive() error {
	return c.conn.Send([]byte("\r\n\r\n"), c.cfg.ServerAddr)
}

// buildRequest creates a SIP request with standard headers.
func (c *Client) buildRequest(method, requestURI string, extraHeaders map[string]string) *Message {
	seq := c.cseq.Add(1)
	localAddr := c.conn.LocalAddr().(*net.UDPAddr)

	msg := &Message{
		Method:     method,
		RequestURI: requestURI,
	}

	fromTag := generateBranch()[:8]
	msg.SetHeader("From", fmt.Sprintf("<sip:%s@%s>;tag=%s",
		c.cfg.Username, c.cfg.Domain, fromTag))
	msg.SetHeader("To", fmt.Sprintf("<sip:%s@%s>",
		c.cfg.Username, c.cfg.Domain))
	msg.SetHeader("Call-ID", c.callID)
	msg.SetHeader("CSeq", fmt.Sprintf("%d %s", seq, method))
	msg.SetHeader("Contact", fmt.Sprintf("<sip:%s@%s:%d>",
		c.cfg.Username, localAddr.IP.String(), localAddr.Port))
	msg.SetHeader("Max-Forwards", "70")
	msg.SetHeader("User-Agent", "xphone")

	for k, v := range extraHeaders {
		msg.SetHeader(k, v)
	}

	return msg
}

// contextTimeout extracts the remaining time from a context deadline,
// capped at maxTimeout. Returns maxTimeout if the context has no deadline.
func contextTimeout(ctx context.Context, maxTimeout time.Duration) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining < maxTimeout {
			return remaining
		}
	}
	return maxTimeout
}
