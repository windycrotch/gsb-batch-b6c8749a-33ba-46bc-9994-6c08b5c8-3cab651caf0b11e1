// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

//go:build linux || darwin

package demo_test

import (
	"errors"
	"net"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/examples/internal/demo"
	"github.com/hmdsefi/tenure/static"
)

// unanswered returns the address of a listener whose accept queue is full, so that the kernel
// drops each further SYN and a connect to it waits, as one to a Service whose endpoints are
// changing can. It skips the test when the kernel answers every connect.
func unanswered(t *testing.T) string {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Close(fd) })
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Listen(fd, 0); err != nil {
		t.Fatal(err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(err)
	}
	in4, ok := sa.(*syscall.SockaddrInet4)
	if !ok {
		t.Fatalf("listener address %T, want IPv4", sa)
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(in4.Port))
	// Fill the accept queue, which nothing drains, until a connect gets no answer.
	for range 64 {
		d := net.Dialer{Timeout: 300 * time.Millisecond}
		c, err := d.Dial("tcp", addr)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				return addr
			}
			t.Fatalf("connect to the listener: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
	}
	t.Skip("the kernel answered every connect to a listener that accepts nothing")
	return ""
}

// TestClientUnansweredConnect checks that a connect nobody answers fails as a dial error within a
// few seconds, the request unsent, when the Client uses its default transport: here to the url's
// host, which takes every request while the Router names no member.
func TestClientUnansweredConnect(t *testing.T) {
	addr := unanswered(t)
	m, err := static.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	r, err := tenure.NewRouter(m, []tenure.Space{{Name: "orders", Shards: 1}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	c := &demo.Client{Router: r, Space: "orders"}

	start := time.Now()
	res, err := c.Post(testCtx(t, 20*time.Second), "http://"+addr+"/orders", "k", []byte(`{}`))
	took := time.Since(start)
	var op *net.OpError
	if !errors.As(err, &op) || op.Op != "dial" || res.Sends != 1 {
		t.Fatalf("Client.Post to %s = %+v, %v after %v; want a dial error after 1 send", addr, res, err, took)
	}
	if took > 5*time.Second {
		t.Errorf("Client.Post gave up after %v, want within 5s", took)
	}
}
