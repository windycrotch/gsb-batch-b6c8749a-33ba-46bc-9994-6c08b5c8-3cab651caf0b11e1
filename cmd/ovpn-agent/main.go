package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"ovpn/internal/diagnostics"
	"ovpn/internal/logx"
	"ovpn/internal/stats"
	"ovpn/internal/store/remote"
	"ovpn/internal/telegrambot"
)

// main wires dependencies, starts workers, and blocks until shutdown.
func main() {
	var listen string
	var xrayAPI string
	var dbPath string
	var poll string
	var logLevelRaw string
	var certFile string
	var spikeDeltaBytes int64
	var connectionDiagnostics string
	var xrayAccessLogPath string
	var accessLogMaxBytes int64
	var debug bool

	flag.StringVar(&listen, "listen", ":9090", "HTTP listen address")
	flag.StringVar(&xrayAPI, "xray-api", "xray:10085", "Xray API address")
	flag.StringVar(&dbPath, "db-path", "/var/lib/ovpn-agent", "database directory")
	flag.StringVar(&poll, "poll-interval", "30s", "stats polling interval")
	flag.StringVar(&logLevelRaw, "log-level", strings.TrimSpace(os.Getenv("OVPN_AGENT_LOG_LEVEL")), "Log level: debug|info|warn|error (default: env OVPN_AGENT_LOG_LEVEL or info)")
	flag.StringVar(&certFile, "cert-file", strings.TrimSpace(os.Getenv("OVPN_AGENT_CERT_FILE")), "Optional path to fullchain certificate file for expiry monitoring")
	flag.Int64Var(&spikeDeltaBytes, "spike-delta-bytes", envInt64("OVPN_AGENT_SPIKE_DELTA_BYTES", stats.DefaultUserSpikeDeltaBytes), "Per-user delta threshold for spike events")
	flag.StringVar(&connectionDiagnostics, "connection-diagnostics", strings.TrimSpace(os.Getenv("OVPN_CONNECTION_DIAGNOSTICS")), "Connection diagnostics mode: off|basic|debug")
	flag.StringVar(&xrayAccessLogPath, "xray-access-log", envOr("OVPN_XRAY_ACCESS_LOG", diagnostics.DefaultAccessLogPath), "Xray access log path for connection diagnostics")
	flag.Int64Var(&accessLogMaxBytes, "access-log-max-bytes", envInt64("OVPN_XRAY_ACCESS_LOG_MAX_BYTES", 30*1024*1024), "Maximum raw Xray access log size before truncation")
	flag.BoolVar(&debug, "debug", false, "Enable debug logging (shorthand for --log-level=debug)")
	flag.Parse()

	if debug {
		logLevelRaw = "debug"
	}
	level, err := logx.ParseLevel(logLevelRaw)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid log level: %v\n", err)
		os.Exit(2)
	}
	logger := logx.NewTextLogger(level).With("component", "ovpn-agent")
	slog.SetDefault(logger)

	// Resolve the bearer token after dbPath is known so it can be persisted: an explicit
	// OVPN_AGENT_TOKEN wins and is saved, otherwise a previously saved token is reused. This keeps
	// auth from being silently disabled by a deploy that renders an empty token (e.g. an older CLI).
	authToken := resolveAgentToken(strings.TrimSpace(os.Getenv("OVPN_AGENT_TOKEN")), dbPath, logger)

	interval, err := time.ParseDuration(poll)
	if err != nil {
		logger.Error("invalid poll interval", "poll_interval", poll, "error", err)
		os.Exit(2)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, err := remote.Open(ctx, dbPath)
	if err != nil {
		logger.Error("open remote store failed", "db_path", dbPath, "error", err)
		os.Exit(1)
	}
	defer store.Close()

	metrics := newAgentMetrics(prometheus.DefaultRegisterer)
	connectionDiagnostics = diagnostics.NormalizeMode(connectionDiagnostics)
	var runtimeMu sync.Mutex
	runtime := &runtimeGateway{
		apiAddr:  xrayAPI,
		mu:       &runtimeMu,
		logger:   logger,
		observer: metrics,
	}
	// converger is the single serialized authority that projects the database policy/ban
	// state onto Xray for every endpoint and the periodic collector enforcement.
	converger := NewCoordinator(store, runtime, logger, metrics)

	quotaEnforcer := &stats.QuotaEnforcer{
		Store:                     store,
		Runtime:                   runtime,
		DefaultWindow30DQuotaByte: stats.DefaultWindow30DQuotaBytes,
		Window:                    stats.DefaultQuotaWindow,
		Logger:                    logger,
		OnEvent:                   metrics.observeQuotaEvent,
		OnBlockedUsers:            metrics.setQuotaBlockedUsers,
		OnUsageBands:              metrics.setQuotaUsageBands,
		OnNotify: func(event, message string) {
			payload := telegrambot.NotifyEvent{
				Event:    event,
				Status:   "success",
				Severity: "warning",
				Source:   "ovpn-agent",
				Message:  message,
			}
			if err := postNotifyEvent(context.Background(), payload); err != nil {
				logger.Debug("telegram quota notify skipped", "event", event, "error", err)
			}
		},
	}
	expiryEnforcer := &stats.ExpiryEnforcer{
		Store:   store,
		Runtime: runtime,
		Logger:  logger,
	}

	collector := &stats.Collector{
		Store:           store,
		APIAddr:         xrayAPI,
		Interval:        interval,
		InboundTag:      "vless-reality",
		SpikeDeltaBytes: spikeDeltaBytes,
		Logger:          logger,
		Observer:        metrics,
		Quota:           quotaEnforcer,
		Expiry:          expiryEnforcer,
		// Route periodic enforcement through the same serialized coordinator as the HTTP
		// endpoints. Detach from the collector's cancellable context so a reconcile already
		// inside its runtime-write phase is not aborted mid-RPC by the shutdown signal; the
		// coordinator bounds each RPC and is drained explicitly during shutdown.
		Converge: func(cctx context.Context, now time.Time) error {
			convCtx, cancelConv := context.WithTimeout(context.WithoutCancel(cctx), 20*time.Second)
			defer cancelConv()
			_, err := converger.ReconcileAll(convCtx, now)
			return err
		},
	}
	go func() {
		if err := collector.Run(ctx); err != nil && err != context.Canceled {
			logger.Warn("collector stopped with error", "error", err)
		}
	}()

	if diagnostics.DiagnosticsEnabled(connectionDiagnostics) {
		tailer := &diagnostics.Tailer{
			Store:         store,
			Path:          xrayAccessLogPath,
			Mode:          connectionDiagnostics,
			MaxBytes:      accessLogMaxBytes,
			Logger:        logger,
			Observer:      metrics,
			DebugEventCap: remote.DefaultDebugEventCap,
		}
		go func() {
			if err := tailer.Run(ctx); err != nil && err != context.Canceled {
				logger.Warn("connection diagnostics tailer stopped with error", "error", err)
			}
		}()
	} else {
		logger.Info("connection diagnostics disabled")
	}

	go func() {
		ticker := time.NewTicker(10 * time.Minute)
		defer ticker.Stop()
		metrics.observeCertExpiry(certFile, logger)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				metrics.observeCertExpiry(certFile, logger)
			}
		}
	}()

	refreshMetrics := newMetricsRefreshFunc(store, logger, metrics)
	refreshMetrics(ctx)
	if _, err := converger.ReconcileAll(ctx, time.Now().UTC()); err != nil {
		logger.Warn("initial convergence failed", "error", err)
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				refreshMetrics(ctx)
			}
		}
	}()

	mux := http.NewServeMux()
	registerHTTPRoutes(ctx, mux, routeDeps{
		haMetricsURL: strings.TrimSpace(os.Getenv("OVPN_HAPROXY_METRICS_URL")),
		store:        store,
		collector:    collector,
		quota:        quotaEnforcer,
		expiry:       expiryEnforcer,
		runtime:      runtime,
		converger:    converger,
		metrics:      metrics,
		logger:       logger,
		xrayAPI:      xrayAPI,
		dbPath:       dbPath,
		refreshOnce:  refreshMetrics,
	})

	srv := &http.Server{
		Addr:              listen,
		Handler:           withRequestLogging(logger, requireAgentToken(authToken, mux)),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		logger.Info("ovpn-agent listening", "listen", listen, "xray_api", xrayAPI, "poll_interval", interval.String(), "db_path", dbPath, "cert_file", certFile, "log_level", level.String(), "auth", authToken != "", "connection_diagnostics", connectionDiagnostics)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server failed", "error", err)
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	logger.Info("shutdown signal received")

	// Give in-flight runtime writes a bounded window to finish (or fail explicitly). The
	// per-RPC coordinator timeout bounds individual Xray calls; the drain below waits for
	// every admitted convergence operation.
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	// Stop background workers (collector/tailer/metrics tickers) from starting new cycles.
	cancel()

	// Stop accepting new HTTP requests and wait for in-flight handlers. Each mutating handler
	// runs inside the coordinator's tracked serialized section.
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("graceful HTTP shutdown failed", "error", err)
	}

	// Wait for any convergence operation still in its runtime-write phase (e.g. a collector
	// reconcile that started just before the signal). After this returns no coordinator
	// operation can still write to Xray, so shutdown cannot leave an orphan user behind.
	if err := converger.Shutdown(shutdownCtx); err != nil {
		logger.Warn("convergence drain did not complete", "error", err)
	}
	logger.Info("ovpn-agent stopped")
}
