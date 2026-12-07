// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package pulsar

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// multiHostFakeBroker is a minimal Pulsar binary-protocol broker used to verify
// the client-level multi-host failover path through NewClient/CreateProducer.
// It answers the handshake, partitioned-metadata, lookup and producer commands.
type multiHostFakeBroker struct {
	ln     net.Listener
	addr   string
	stopCh chan struct{}

	accepts         atomic.Int32
	connects        atomic.Int32
	lookups         atomic.Int32
	metadataReqs    atomic.Int32
	producerCreates atomic.Int32

	mu    sync.Mutex
	conns []net.Conn
	wg    sync.WaitGroup
	once  sync.Once
}

func startMultiHostFakeBroker(t *testing.T) *multiHostFakeBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	b := &multiHostFakeBroker{
		ln:     ln,
		addr:   ln.Addr().String(),
		stopCh: make(chan struct{}),
	}
	t.Cleanup(b.close)
	go b.serve()
	return b
}

func (b *multiHostFakeBroker) serve() {
	for {
		c, err := b.ln.Accept()
		if err != nil {
			return
		}
		b.accepts.Add(1)
		b.mu.Lock()
		b.conns = append(b.conns, c)
		b.mu.Unlock()
		b.wg.Add(1)
		go b.handleConn(c)
	}
}

func (b *multiHostFakeBroker) close() {
	b.once.Do(func() { close(b.stopCh) })
	_ = b.ln.Close()
	b.mu.Lock()
	conns := append([]net.Conn(nil), b.conns...)
	b.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	b.wg.Wait()
}

func (b *multiHostFakeBroker) handleConn(c net.Conn) {
	defer b.wg.Done()
	defer func() { _ = c.Close() }()

	for {
		cmd, err := readMultiHostFrame(c)
		if err != nil {
			return
		}
		switch cmd.GetType() {
		case pb.BaseCommand_CONNECT:
			b.connects.Add(1)
			reply := &pb.BaseCommand{
				Type: pb.BaseCommand_CONNECTED.Enum(),
				Connected: &pb.CommandConnected{
					ServerVersion:   proto.String("fake-multi-host-broker"),
					ProtocolVersion: proto.Int32(internal.PulsarProtocolVersion),
					MaxMessageSize:  proto.Int32(5 * 1024 * 1024),
				},
			}
			if err := writeMultiHostFrame(c, reply); err != nil {
				return
			}

		case pb.BaseCommand_PARTITIONED_METADATA:
			b.metadataReqs.Add(1)
			id := cmd.GetPartitionMetadata().GetRequestId()
			reply := &pb.BaseCommand{
				Type: pb.BaseCommand_PARTITIONED_METADATA_RESPONSE.Enum(),
				PartitionMetadataResponse: &pb.CommandPartitionedTopicMetadataResponse{
					RequestId:  proto.Uint64(id),
					Partitions: proto.Uint32(0),
				},
			}
			if err := writeMultiHostFrame(c, reply); err != nil {
				return
			}

		case pb.BaseCommand_LOOKUP:
			b.lookups.Add(1)
			id := cmd.GetLookupTopic().GetRequestId()
			reply := &pb.BaseCommand{
				Type: pb.BaseCommand_LOOKUP_RESPONSE.Enum(),
				LookupTopicResponse: &pb.CommandLookupTopicResponse{
					RequestId:        proto.Uint64(id),
					Response:         pb.CommandLookupTopicResponse_Connect.Enum(),
					BrokerServiceUrl: proto.String("pulsar://" + b.addr),
					Authoritative:    proto.Bool(false),
				},
			}
			if err := writeMultiHostFrame(c, reply); err != nil {
				return
			}

		case pb.BaseCommand_PRODUCER:
			b.producerCreates.Add(1)
			req := cmd.GetProducer()
			reply := &pb.BaseCommand{
				Type: pb.BaseCommand_PRODUCER_SUCCESS.Enum(),
				ProducerSuccess: &pb.CommandProducerSuccess{
					RequestId:     proto.Uint64(req.GetRequestId()),
					ProducerName:  proto.String("fake-producer-" + req.GetProducerName()),
					ProducerReady: proto.Bool(true),
				},
			}
			if err := writeMultiHostFrame(c, reply); err != nil {
				return
			}

		case pb.BaseCommand_CLOSE_PRODUCER:
			id := cmd.GetCloseProducer().GetRequestId()
			reply := &pb.BaseCommand{
				Type:    pb.BaseCommand_SUCCESS.Enum(),
				Success: &pb.CommandSuccess{RequestId: proto.Uint64(id)},
			}
			if err := writeMultiHostFrame(c, reply); err != nil {
				return
			}

		case pb.BaseCommand_PING:
			reply := &pb.BaseCommand{
				Type: pb.BaseCommand_PONG.Enum(),
				Pong: &pb.CommandPong{},
			}
			if err := writeMultiHostFrame(c, reply); err != nil {
				return
			}

		default:
			// Ignore auth refresh, flow, acks and other commands.
		}
	}
}

func readMultiHostFrame(r io.Reader) (*pb.BaseCommand, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	frameSize := binary.BigEndian.Uint32(header[:])
	if frameSize < 4 || frameSize > 6*1024*1024 {
		return nil, fmt.Errorf("invalid frame size %d", frameSize)
	}
	frame := make([]byte, frameSize)
	if _, err := io.ReadFull(r, frame); err != nil {
		return nil, err
	}
	cmdSize := binary.BigEndian.Uint32(frame[:4])
	if cmdSize > frameSize-4 {
		return nil, fmt.Errorf("invalid command size %d", cmdSize)
	}
	cmd := &pb.BaseCommand{}
	if err := proto.Unmarshal(frame[4:4+cmdSize], cmd); err != nil {
		return nil, err
	}
	return cmd, nil
}

func writeMultiHostFrame(w io.Writer, cmd *pb.BaseCommand) error {
	payload, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	header := make([]byte, 8)
	binary.BigEndian.PutUint32(header[0:4], uint32(len(payload)+4))
	binary.BigEndian.PutUint32(header[4:8], uint32(len(payload)))
	if _, err := w.Write(header); err != nil {
		return err
	}
	_, err = w.Write(payload)
	return err
}

func freeMultiHostPort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

// A1 (client level): a multi-host URL whose first host refuses and whose second
// host is a working broker lets CreateProducer succeed through the real client
// chain; the producer is backed by a connection to the reachable host.
func TestClientMultiHostFailoverCreateProducer(t *testing.T) {
	broker := startMultiHostFakeBroker(t)
	badAddr := freeMultiHostPort(t)

	client, err := NewClient(ClientOptions{
		URL:               fmt.Sprintf("pulsar://%s,%s", badAddr, broker.addr),
		ConnectionTimeout: 2 * time.Second,
		OperationTimeout:  10 * time.Second,
		KeepAliveInterval: 30 * time.Second,
		Logger:            log.DefaultNopLogger(),
	})
	require.NoError(t, err)
	defer client.Close()

	producer, err := client.CreateProducer(ProducerOptions{
		Topic: "persistent://public/default/multi-host-failover-topic",
	})
	require.NoError(t, err)
	defer producer.Close()
	require.NotNil(t, producer)

	assert.Eventually(t, func() bool { return broker.producerCreates.Load() >= 1 },
		5*time.Second, 20*time.Millisecond)
	assert.GreaterOrEqual(t, broker.connects.Load(), int32(1))
	assert.GreaterOrEqual(t, broker.lookups.Load(), int32(1))
	assert.GreaterOrEqual(t, broker.metadataReqs.Load(), int32(1))
}

// A2 (client level): when every configured host is unreachable, CreateProducer
// fails with the pool's distinguishable exhaustion error (reachable via
// errors.As/Is through the lookup retry join), never with InvalidConfiguration.
func TestClientMultiHostAllUnreachableErrorDistinctFromInvalidConfiguration(t *testing.T) {
	bad1 := freeMultiHostPort(t)
	bad2 := freeMultiHostPort(t)

	client, err := NewClient(ClientOptions{
		URL:               fmt.Sprintf("pulsar://%s,%s", bad1, bad2),
		ConnectionTimeout: 200 * time.Millisecond,
		OperationTimeout:  1500 * time.Millisecond,
		KeepAliveInterval: time.Second,
		Logger:            log.DefaultNopLogger(),
	})
	require.NoError(t, err)
	defer client.Close()

	_, err = client.CreateProducer(ProducerOptions{
		Topic: "persistent://public/default/multi-host-all-down-topic",
	})
	require.Error(t, err)

	var pulsarErr *Error
	if errors.As(err, &pulsarErr) {
		assert.NotEqual(t, InvalidConfiguration, pulsarErr.Result(),
			"connectivity exhaustion must not be reported as invalid configuration: %v", err)
	}

	var exhausted *internal.AllHostsUnreachableError
	require.True(t, errors.As(err, &exhausted),
		"expected *internal.AllHostsUnreachableError in the error chain, got: %v", err)
	assert.True(t, errors.Is(err, internal.ErrAllHostsUnreachable))
	assert.Len(t, exhausted.Attempts, 2)
}

// Configuration validation still rejects malformed multi-host URLs with
// InvalidConfiguration before any pool is created.
func TestClientInvalidMultiHostURLStillInvalidConfiguration(t *testing.T) {
	_, err := NewClient(ClientOptions{
		URL:    "pulsar://host1:6650,[not-a-host]:6650",
		Logger: log.DefaultNopLogger(),
	})
	require.Error(t, err)
	var pulsarErr *Error
	require.True(t, errors.As(err, &pulsarErr))
	assert.Equal(t, InvalidConfiguration, pulsarErr.Result())
}

// A1 against a real broker: a multi-host binary URL whose first host refuses
// connections lets CreateProducer succeed by switching to the reachable host.
// This exercises the production dial path (not a test double).
func TestClientMultiHostFailoverAgainstRealBroker(t *testing.T) {
	badAddr := freeMultiHostPort(t)

	// serviceURL is the package's live-broker URL; take its host part so the
	// listing keeps the same scheme and listener configuration.
	brokerURL := strings.TrimPrefix(serviceURL, "pulsar://")
	client, err := NewClient(ClientOptions{
		URL:               fmt.Sprintf("pulsar://%s,%s", badAddr, brokerURL),
		ConnectionTimeout: 2 * time.Second,
		OperationTimeout:  10 * time.Second,
		Logger:            log.DefaultNopLogger(),
	})
	require.NoError(t, err)
	defer client.Close()

	topic := "persistent://public/default/multi-host-failover-real-" + generateRandomName()
	producer, err := client.CreateProducer(ProducerOptions{Topic: topic})
	require.NoError(t, err)
	require.NotNil(t, producer)

	consumer, err := client.Subscribe(ConsumerOptions{
		Topic:                       topic,
		SubscriptionName:            "multi-host-failover-real-sub",
		SubscriptionInitialPosition: SubscriptionPositionEarliest,
	})
	require.NoError(t, err)
	require.NoError(t, consumer.Unsubscribe())
	consumer.Close()
	producer.Close()
}
