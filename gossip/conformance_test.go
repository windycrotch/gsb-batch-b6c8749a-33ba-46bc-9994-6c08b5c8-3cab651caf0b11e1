// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package gossip_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hmdsefi/tenure"
	"github.com/hmdsefi/tenure/core"
	"github.com/hmdsefi/tenure/gossip"
	"github.com/hmdsefi/tenure/membershiptest"
)

// conformanceSettle is the membershiptest fixture's Settle. With the fast test timings a change
// reaches the other members of a case in tens of milliseconds, and Propagation estimates less;
// the rest is room for 23 cases of up to five members each gossiping at once under the race
// detector on a loaded runner.
const conformanceSettle = 2 * time.Second

// groups numbers the conformance groups, for their cluster labels.
var groups atomic.Int64

// TestATGSP23Conformance runs the membershiptest conformance suite against gossip (GSP-950):
// each case on a group of eight free ports of 127.0.0.1, instance i binding port i with the Local
// profile, the fast test timings and a RejoinInterval of 200 ms, and every instance listing all
// eight addresses as Seeds. The group is neither Listed nor an Observer, so Watch/WithoutJoin
// skips; a Membership implements tenure.PropagationEstimator and tenure.LeaveScheduler, so
// Propagation/Estimate and LeaveAt/Set run. The acceptance test's steps were written from the
// issue's text: the original text is unavailable.
func TestATGSP23Conformance(t *testing.T) {
	m, err := gossip.Members(gossip.Config{})
	if err != nil {
		t.Fatal(err)
	}
	var probe tenure.Membership = m
	if _, ok := probe.(tenure.PropagationEstimator); !ok {
		t.Fatal("Membership does not implement tenure.PropagationEstimator")
	}
	if _, ok := probe.(tenure.LeaveScheduler); !ok {
		t.Fatal("Membership does not implement tenure.LeaveScheduler")
	}
	membershiptest.Run(t, conformanceGroup)
}

// conformanceGroup returns GSP-950's fixture for one case. Its eight ports are held from the
// start, so no other case, and no outgoing connection, can take them; instance i's port is
// released just before the instance binds it in Join. Every group has a cluster label of its
// own, so an instance whose rejoin loop reaches a port that another group has taken since cannot
// merge the two groups.
func conformanceGroup(t *testing.T, ids []string) membershiptest.Fixture {
	ports := holdPorts(t, len(ids))
	seeds := make([]string, len(ports))
	for i, p := range ports {
		seeds[i] = addrOf(p.port)
	}
	cluster := fmt.Sprintf("conformance-%d", groups.Add(1))
	var made int
	return membershiptest.Fixture{
		New: func() tenure.Membership {
			if made == len(ports) {
				t.Fatalf("more than %d instances", len(ports))
			}
			p := ports[made]
			made++
			cfg := gossip.Config{
				BindAddr:       addrOf(p.port),
				Seeds:          seeds,
				Profile:        gossip.Local,
				Cluster:        cluster,
				RetryInterval:  50 * time.Millisecond,
				RejoinInterval: 200 * time.Millisecond,
				Tune:           fastTune,
			}
			return &conformanceMember{Membership: newMembership(t, cfg), port: p}
		},
		Settle: conformanceSettle,
	}
}

// conformanceMember is a Membership of a conformance group that hands its held port over to
// gossip when it joins. All other methods are the Membership's.
type conformanceMember struct {
	*gossip.Membership
	port *heldPort
}

// Join releases the instance's port and joins. When something took the port in the moment
// between, it tries again for a while.
func (c *conformanceMember) Join(ctx context.Context, self core.Member) error {
	c.port.release()
	for range 20 {
		err := c.Membership.Join(ctx, self)
		if err == nil || !errors.Is(err, syscall.EADDRINUSE) && !strings.Contains(err.Error(), "address already in use") {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
	return c.Membership.Join(ctx, self)
}

// heldPort is a port of 127.0.0.1 held for TCP and UDP until released. A connection to the held
// TCP port is accepted and closed at once, so a member joining through it fails fast, as it does
// through a port nobody listens on.
type heldPort struct {
	port int
	tcp  net.Listener
	udp  net.PacketConn
	once sync.Once
	done chan struct{}
}

// holdPorts holds n distinct ports of 127.0.0.1, each free for both TCP and UDP, until they are
// released or the test ends.
func holdPorts(t *testing.T, n int) []*heldPort {
	t.Helper()
	ports := make([]*heldPort, 0, n)
	t.Cleanup(func() {
		for _, p := range ports {
			p.release()
		}
	})
	for tries := 0; len(ports) < n; tries++ {
		if tries == 50*n {
			t.Fatalf("no %d ports of 127.0.0.1 free for both TCP and UDP", n)
		}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := l.Addr().(*net.TCPAddr).Port //nolint:errcheck // a TCP listener's address
		pc, err := net.ListenPacket("udp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
		if err != nil {
			_ = l.Close()
			continue
		}
		p := &heldPort{port: port, tcp: l, udp: pc, done: make(chan struct{})}
		go p.refuse()
		ports = append(ports, p)
	}
	return ports
}

// refuse accepts and closes connections to the held TCP port until it is released.
func (p *heldPort) refuse() {
	defer close(p.done)
	for {
		c, err := p.tcp.Accept()
		if err != nil {
			return
		}
		_ = c.Close()
	}
}

// release closes the port's listeners, once, and waits until refuse has returned.
func (p *heldPort) release() {
	p.once.Do(func() {
		_ = p.tcp.Close()
		_ = p.udp.Close()
		<-p.done
	})
}
