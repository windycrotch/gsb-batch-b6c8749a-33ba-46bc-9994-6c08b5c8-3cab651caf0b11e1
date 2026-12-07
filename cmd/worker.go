package cmd

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/jesseheady/technician/internal/budget"
	"github.com/jesseheady/technician/internal/config"
	"github.com/jesseheady/technician/internal/exporter"
	"github.com/jesseheady/technician/internal/history"
	"github.com/jesseheady/technician/internal/metrics"
	"github.com/jesseheady/technician/internal/notify"
	"github.com/jesseheady/technician/internal/remotewrite"
	"github.com/jesseheady/technician/internal/scheduler"
	"github.com/jesseheady/technician/internal/server"
	"github.com/jesseheady/technician/internal/status"
	"github.com/spf13/cobra"
)

var workerCmd = &cobra.Command{
	Use:   "worker",
	Short: "Run as a long-running worker with scheduled checks and /metrics endpoint",
	RunE:  runWorker,
}

func init() {
	addFilterFlags(workerCmd)
	rootCmd.AddCommand(workerCmd)
}

func runWorker(cmd *cobra.Command, args []string) error {
	cfg, err := config.Load(cfgFile)
	if err != nil {
		return err
	}
	applyLogConfig(cfg)

	checks, err := loadFilteredChecks(cfg)
	if err != nil {
		slog.Warn("No checks loaded", "error", err)
		checks = nil
	}

	// Load budgets (optional — not an error if missing)
	budgets, err := budget.LoadBudgetsFromDir(cfgFile)
	if err != nil {
		slog.Info("No budgets loaded", "error", err)
	} else {
		slog.Info("Loaded budgets", "count", len(budgets))
	}

	metrics.SetMaxCheckCardinality(cfg.Metrics.Prometheus.MaxCheckCardinality)

	slog.Info("Loaded configuration",
		"origins", len(cfg.Origins),
		"checks", len(checks),
		"origin", originID,
		"listen", cfg.Metrics.Prometheus.Listen,
		"max_check_cardinality", cfg.Metrics.Prometheus.MaxCheckCardinality,
	)

	registry := scheduler.NewCheckerRegistry()
	registry.RegisterMap(newCheckers(cfg))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Tracing is a no-op unless metrics.otel.endpoint is set.
	shutdownOTEL, err := metrics.InitOTEL(ctx, &cfg.Metrics.OTEL, cfg.Service)
	if err != nil {
		return fmt.Errorf("initializing OTLP tracing: %w", err)
	}
	// Metric export is additionally gated on metrics.otel.metrics.
	shutdownOTELMetrics, err := metrics.InitOTELMetrics(ctx, &cfg.Metrics.OTEL, cfg.Service)
	if err != nil {
		return fmt.Errorf("initializing OTLP metrics: %w", err)
	}
	defer func() {
		// The run context is cancelled by the time this fires, so give the
		// exporters their own deadline to flush pending spans and metrics.
		flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer flushCancel()
		if err := shutdownOTEL(flushCtx); err != nil {
			slog.Warn("OTLP trace shutdown failed", "error", err)
		}
		if err := shutdownOTELMetrics(flushCtx); err != nil {
			slog.Warn("OTLP metric shutdown failed", "error", err)
		}
	}()

	// Remote-write pushes a metric snapshot on a timer when a URL is configured.
	if rwURL := cfg.Metrics.Prometheus.RemoteWriteURL; rwURL != "" {
		rw, err := remotewrite.New(ctx, remotewrite.Options{
			URL:      rwURL,
			Interval: cfg.Metrics.Prometheus.RemoteWriteInterval,
			SigV4:    cfg.Metrics.Prometheus.RemoteWriteSigV4,
			Region:   cfg.Metrics.Prometheus.RemoteWriteRegion,
			Headers:  cfg.Metrics.Prometheus.RemoteWriteHeaders,
		})
		if err != nil {
			return fmt.Errorf("initializing remote-write: %w", err)
		}
		go rw.Run(ctx)
	}

	sched := scheduler.New(cfg, checks, registry, originID)
	if err := sched.Start(ctx); err != nil {
		return err
	}

	dataDir := os.Getenv("TECHNICIAN_DATA_DIR")
	if dataDir == "" {
		dataDir = "/var/lib/technician"
	}
	store := status.NewStore(cfg.Service, cfg.ResolveOrigin(originID), filepath.Join(dataDir, "status.json"))
	store.Reconcile(checks)

	// Optional long-term history (SQLite). Off unless persistence.enabled.
	if cfg.Persistence.Enabled {
		hist, err := history.New(filepath.Join(dataDir, "results.db"), cfg.Persistence.Retention)
		if err != nil {
			return fmt.Errorf("initializing history store: %w", err)
		}
		store.SetHistory(hist)
		defer func() {
			if err := hist.Close(); err != nil {
				slog.Warn("history store close failed", "error", err)
			}
		}()
		slog.Info("Long-term history enabled", "retention", cfg.Persistence.Retention)
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.Handle("/probe", exporter.NewBlackboxHandler()) // Blackbox Exporter API contract
	// Keep /health responsive while draining: it reports the storage write state
	// the whole time, and adds a draining marker so an orchestrator can tell a
	// shutdown in progress from a wedged worker. The process only closes the
	// listener after the drain completes.
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		healthy, draining, failures := store.HealthStatus()
		if !healthy {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintf(w, "status store writes failing: %d consecutive failures", failures)
			if draining {
				fmt.Fprint(w, " (draining)")
			}
			fmt.Fprint(w, "\n")
			return
		}
		w.WriteHeader(http.StatusOK)
		if draining {
			w.Write([]byte("draining\n"))
			return
		}
		w.Write([]byte("ok"))
	})
	mux.Handle("/api/", status.Handler(store))
	mux.Handle("/", status.Handler(store))

	httpServer := &http.Server{
		Addr:           cfg.Metrics.Prometheus.Listen,
		Handler:        server.Gzip(mux),
		ReadTimeout:    15 * time.Second,
		WriteTimeout:   30 * time.Second, // allow time for /probe endpoint (up to 30s)
		IdleTimeout:    60 * time.Second,
		MaxHeaderBytes: 1 << 20, // 1 MB
	}

	go func() {
		slog.Info("Starting server", "addr", cfg.Metrics.Prometheus.Listen)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("Server error", "error", err)
		}
	}()

	// Webhook notifications (nil if none configured)
	notifier := notify.NewManager(cfg.Webhooks)

	// Drain results: store + budget evaluation + notifications + log.
	// drainDone closes once every published result has been through the store
	// (and budget evaluation), so a shutdown can wait for that handoff before
	// saving the file. Notifications are dispatched asynchronously and tracked
	// separately by notifier.Wait.
	drainDone := make(chan struct{})
	origin := cfg.ResolveOrigin(originID)
	drain := &resultDrain{ctx: ctx, store: store, notifier: notifier, budgets: budgets, origin: origin}
	go func() {
		defer close(drainDone)
		for result := range sched.Results() {
			drain.process(result)
		}
	}()

	// Periodically persist status store + daily backup
	go func() {
		saveTicker := time.NewTicker(60 * time.Second)
		backupTicker := time.NewTicker(1 * time.Hour) // checks daily (idempotent)
		defer saveTicker.Stop()
		defer backupTicker.Stop()
		for {
			select {
			case <-saveTicker.C:
				if err := store.Save(); err != nil {
					metrics.RecordStatusStoreWriteError()
				}
			case <-backupTicker.C:
				store.SaveBackup()
			case <-ctx.Done():
				return
			}
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	grace := cfg.Shutdown.Grace
	slog.Info("Shutting down", "grace", grace)

	// Mark the drain so /health keeps distinguishing a storage-write failure
	// from the worker simply going away for the whole window.
	store.BeginDrain()

	// Stop scheduling new runs. A check mid-retry may finish inside the grace
	// window and publish its one final result; anything still unfinished when
	// the window closes is cancelled and its half-finished result is discarded.
	// Stop closes the results channel once every check goroutine has exited.
	sched.Stop(grace)

	// Every result the scheduler published has now passed through the drain
	// loop (store.Push + budget evaluation). Wait for that handoff to complete
	// before saving, so the file on disk matches what the status page showed.
	<-drainDone

	// Let webhook sends for those results finish, but don't hang shutdown on a
	// slow endpoint.
	if !notifier.WaitTimeout(5 * time.Second) {
		slog.Warn("Webhook sends still in flight at shutdown deadline")
	}

	// Persist the drained state, then clear /health's draining marker. The
	// listener stays up until after this, so the drain window reports storage
	// health rather than a dead port.
	if err := store.Save(); err != nil {
		metrics.RecordStatusStoreWriteError()
	}
	store.EndDrain()

	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	return httpServer.Shutdown(shutdownCtx)
}
