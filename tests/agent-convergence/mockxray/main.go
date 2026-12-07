// Command mockxray is a minimal in-memory Xray Handler/Stats gRPC server used by the
// agent-convergence acceptance harness. It implements just enough of the Xray command
// API to exercise the real ovpn-agent runtime gateway (AddUser/RemoveUser over gRPC) and
// exposes the resulting membership set over a small HTTP control API for assertions.
//
// It is test infrastructure only: it is never built into the shipped ovpn-agent binary.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	handlercommand "github.com/xtls/xray-core/app/proxyman/command"
	statscommand "github.com/xtls/xray-core/app/stats/command"
	"google.golang.org/protobuf/proto"
)

type memberSet struct {
	mu      sync.Mutex
	members map[string]map[string]struct{}
	adds    atomic.Int64
	removes atomic.Int64
	// addDelayMs, when > 0, delays every AddUser AlterInbound so shutdown-drain timing can
	// be exercised by the acceptance driver.
	addDelayMs atomic.Int64
}

func newMemberSet() *memberSet {
	return &memberSet{members: map[string]map[string]struct{}{}}
}

func (m *memberSet) add(tag, email string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.members[tag] == nil {
		m.members[tag] = map[string]struct{}{}
	}
	m.members[tag][email] = struct{}{}
}

// addIfAbsent inserts the member and reports whether it was already present.
func (m *memberSet) addIfAbsent(tag, email string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.members[tag] == nil {
		m.members[tag] = map[string]struct{}{}
	}
	_, already := m.members[tag][email]
	m.members[tag][email] = struct{}{}
	return already
}

func (m *memberSet) remove(tag, email string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.members[tag] == nil {
		return false
	}
	if _, ok := m.members[tag][email]; !ok {
		return false
	}
	delete(m.members[tag], email)
	return true
}

func (m *memberSet) snapshot() map[string][]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string][]string, len(m.members))
	for tag, set := range m.members {
		emails := make([]string, 0, len(set))
		for email := range set {
			emails = append(emails, email)
		}
		sortStrings(emails)
		out[tag] = emails
	}
	return out
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j], s[j-1]
		}
	}
}

// handlerServer implements HandlerServiceServer.
type handlerServer struct {
	handlercommand.UnimplementedHandlerServiceServer
	set *memberSet
	log *slog.Logger
}

func (s *handlerServer) AlterInbound(ctx context.Context, req *handlercommand.AlterInboundRequest) (*handlercommand.AlterInboundResponse, error) {
	if req == nil || req.Operation == nil {
		return nil, fmt.Errorf("empty alter inbound request")
	}
	opType := req.Operation.Type
	switch {
	case strings.Contains(opType, "AddUserOperation"):
		var op handlercommand.AddUserOperation
		if err := proto.Unmarshal(req.Operation.Value, &op); err != nil {
			return nil, fmt.Errorf("unmarshal AddUserOperation: %w", err)
		}
		if op.User == nil || op.User.Email == "" {
			return nil, fmt.Errorf("add user operation missing email")
		}
		email := op.User.Email
		tag := req.Tag
		// Count the attempt at entry so the acceptance driver can observe the write as
		// in-flight while the configurable delay is still blocking the handler.
		s.set.adds.Add(1)
		if delay := s.set.addDelayMs.Load(); delay > 0 {
			select {
			case <-time.After(time.Duration(delay) * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if s.set.addIfAbsent(tag, email) {
			s.log.Info("mock xray add duplicate", "tag", tag, "email", email)
			return nil, fmt.Errorf("rpc error: code = AlreadyExists desc = proxy/vless: User %s already exists.", email)
		}
		s.log.Info("mock xray user added", "tag", tag, "email", email)
		return &handlercommand.AlterInboundResponse{}, nil

	case strings.Contains(opType, "RemoveUserOperation"):
		var op handlercommand.RemoveUserOperation
		if err := proto.Unmarshal(req.Operation.Value, &op); err != nil {
			return nil, fmt.Errorf("unmarshal RemoveUserOperation: %w", err)
		}
		email := op.Email
		s.set.removes.Add(1)
		if !s.set.remove(req.Tag, email) {
			s.log.Info("mock xray remove absent user", "tag", req.Tag, "email", email)
			return nil, fmt.Errorf("rpc error: code = NotFound desc = failed to remove inbound user %s: user not found", email)
		}
		s.log.Info("mock xray user removed", "tag", req.Tag, "email", email)
		return &handlercommand.AlterInboundResponse{}, nil

	default:
		return nil, fmt.Errorf("unsupported operation type %q", opType)
	}
}

// statsServer implements the minimal StatsService surface the agent probes.
type statsServer struct {
	statscommand.UnimplementedStatsServiceServer
}

func (s *statsServer) QueryStats(context.Context, *statscommand.QueryStatsRequest) (*statscommand.QueryStatsResponse, error) {
	return &statscommand.QueryStatsResponse{}, nil
}

func main() {
	grpcAddr := flag.String("grpc-addr", "127.0.0.1:11085", "gRPC listen address for the Xray API mock")
	httpAddr := flag.String("http-addr", "127.0.0.1:11086", "HTTP control/state listen address")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)
	set := newMemberSet()
	if raw := strings.TrimSpace(os.Getenv("MOCK_XRAY_ADD_DELAY_MS")); raw != "" {
		var ms int64
		if _, err := fmt.Sscanf(raw, "%d", &ms); err == nil && ms > 0 {
			set.addDelayMs.Store(ms)
		}
	}

	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		logger.Error("mock xray grpc listen failed", "addr", *grpcAddr, "error", err)
		os.Exit(1)
	}
	gs := grpc.NewServer()
	handlercommand.RegisterHandlerServiceServer(gs, &handlerServer{set: set, log: logger})
	statscommand.RegisterStatsServiceServer(gs, &statsServer{})
	go func() {
		logger.Info("mock xray gRPC listening", "addr", *grpcAddr)
		if err := gs.Serve(lis); err != nil {
			logger.Error("mock xray grpc serve failed", "error", err)
			os.Exit(1)
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/state", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"members":      set.snapshot(),
			"add_calls":    set.adds.Load(),
			"remove_calls": set.removes.Load(),
		})
	})
	mux.HandleFunc("/control/add-delay", func(w http.ResponseWriter, r *http.Request) {
		ms := r.URL.Query().Get("ms")
		var v int64
		if _, err := fmt.Sscanf(ms, "%d", &v); err != nil {
			writeMockJSON(w, http.StatusBadRequest, map[string]string{"error": "ms must be an integer"})
			return
		}
		set.addDelayMs.Store(v)
		writeMockJSON(w, http.StatusOK, map[string]any{"add_delay_ms": v})
	})
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		writeMockJSON(w, http.StatusOK, map[string]string{"ok": "true"})
	})
	hs := &http.Server{Addr: *httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	logger.Info("mock xray control HTTP listening", "addr", *httpAddr)
	if err := hs.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Error("mock xray http serve failed", "error", err)
		os.Exit(1)
	}
}

func writeMockJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
