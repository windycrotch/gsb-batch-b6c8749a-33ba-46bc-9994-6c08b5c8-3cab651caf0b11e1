package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/riandyrn/otelchi"
	httpSwagger "github.com/swaggo/http-swagger/v2"
	"go.uber.org/zap"

	_ "github.com/Cepat-Kilat-Teknologi/genieacs-relay/docs"
)

// serverConfig holds all server configuration
type serverConfig struct {
	corsOrigins       []string
	corsMaxAge        int
	rateLimitRequests int
	rateLimitWindow   time.Duration
}

// loadNBIAuthConfig loads and validates NBI authentication configuration
func loadNBIAuthConfig() error {
	nbiAuth = getEnv(EnvNBIAuth, BoolStrFalse) == BoolStrTrue
	nbiAuthKey = getEnv(EnvNBIAuthKey, DefaultNBIAuthKey)

	if nbiAuth && nbiAuthKey == "" {
		return fmt.Errorf("NBI_AUTH is enabled but NBI_AUTH_KEY is not set. " +
			"Set NBI_AUTH_KEY environment variable or disable NBI_AUTH")
	}

	logger.Info("NBI authentication", zap.Bool("enabled", nbiAuth))
	return nil
}

// loadMiddlewareAuthConfig loads and validates middleware authentication configuration
func loadMiddlewareAuthConfig() error {
	middlewareAuth = getEnv(EnvMiddlewareAuth, BoolStrFalse) == BoolStrTrue
	authKey = getEnv(EnvAuthKey, DefaultAuthKey)
	nocMCPAPIKey = getEnv(EnvNOCMCPAPIKey, "")

	if middlewareAuth && authKey == "" {
		return fmt.Errorf("MIDDLEWARE_AUTH is enabled but AUTH_KEY is not set. " +
			"Set AUTH_KEY environment variable or disable MIDDLEWARE_AUTH")
	}

	// Without auth every CPE write endpoint (reboot, WLAN, PPPoE, firmware)
	// is open to any in-cluster caller for every tenant, so production
	// refuses to start rather than default to open.
	if isProductionEnv(os.Getenv) && !middlewareAuth {
		return fmt.Errorf("%s must be %q in production", EnvMiddlewareAuth, BoolStrTrue)
	}

	logger.Info("Middleware authentication", zap.Bool("enabled", middlewareAuth))
	return nil
}

// loadTrustedProxiesConfig sets the peers whose X-Forwarded-For and X-Real-IP
// GetClientIP honors. A malformed entry fails startup.
func loadTrustedProxiesConfig() error {
	tp, err := ParseTrustedProxies(getEnv(EnvRateLimitTrustedProxies, ""))
	if err != nil {
		return fmt.Errorf("%s: %w", EnvRateLimitTrustedProxies, err)
	}
	trustedProxies = tp
	logger.Info("Trusted proxies", zap.Int("count", len(tp.prefixes)))
	return nil
}

// loadStaleThresholdConfig loads stale threshold configuration
func loadStaleThresholdConfig() {
	staleThreshold = DefaultStaleThreshold
	if staleMinStr := getEnv(EnvStaleThreshold, ""); staleMinStr != "" {
		if staleMin, err := strconv.Atoi(staleMinStr); err == nil && staleMin > 0 {
			staleThreshold = time.Duration(staleMin) * time.Minute
		}
	}
	logger.Info("Stale device threshold", zap.Duration("threshold", staleThreshold))
}

// loadCORSConfig loads CORS configuration and returns origins slice
func loadCORSConfig() []string {
	originsStr := getEnv(EnvCORSAllowedOrigins, DefaultCORSAllowedOrigins)
	corsOrigins := strings.Split(originsStr, ",")
	for i := range corsOrigins {
		corsOrigins[i] = strings.TrimSpace(corsOrigins[i])
	}

	if originsStr == "*" {
		logger.Info("CORS enabled", zap.String("allowed_origins", "*"))
	} else {
		logger.Info("CORS enabled", zap.Strings("allowed_origins", corsOrigins))
	}
	return corsOrigins
}

// loadRateLimitConfig loads rate limiting configuration
func loadRateLimitConfig() (int, time.Duration) {
	rateLimitRequests := DefaultRateLimitRequests
	if rlReqStr := getEnv(EnvRateLimitRequests, ""); rlReqStr != "" {
		if rlReq, err := strconv.Atoi(rlReqStr); err == nil && rlReq > 0 {
			rateLimitRequests = rlReq
		}
	}

	rateLimitWindow := time.Duration(DefaultRateLimitWindow) * time.Second
	if rlWinStr := getEnv(EnvRateLimitWindow, ""); rlWinStr != "" {
		if rlWin, err := strconv.Atoi(rlWinStr); err == nil && rlWin > 0 {
			rateLimitWindow = time.Duration(rlWin) * time.Second
		}
	}

	logger.Info("Rate limiting configured",
		zap.Int("requests", rateLimitRequests),
		zap.Duration("window", rateLimitWindow))

	return rateLimitRequests, rateLimitWindow
}

// loadCORSMaxAgeConfig loads CORS max-age configuration
func loadCORSMaxAgeConfig() int {
	corsMaxAge := DefaultCORSMaxAge
	if corsMaxAgeStr := getEnv(EnvCORSMaxAge, ""); corsMaxAgeStr != "" {
		if maxAge, err := strconv.Atoi(corsMaxAgeStr); err == nil && maxAge > 0 {
			corsMaxAge = maxAge
		}
	}
	return corsMaxAge
}

// loadOpticalThresholdConfig reads the four optical health classification
// thresholds from env vars OPTICAL_RX_NO_SIGNAL_DBM / _CRITICAL_DBM /
// _WARNING_DBM / _OVERLOAD_DBM. Invalid or empty env vars fall back to
// the package-level defaults from constants.go. Logged once at startup
// so ops can verify the active classification policy.
func loadOpticalThresholdConfig() {
	parseFloat := func(envName string, defaultVal float64) float64 {
		raw := getEnv(envName, "")
		if raw == "" {
			return defaultVal
		}
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			logger.Warn("Invalid optical threshold env var, using default",
				zap.String("env", envName),
				zap.String("value", raw),
				zap.Float64("default", defaultVal),
				zap.Error(err))
			return defaultVal
		}
		return v
	}
	opticalRxNoSignalDBm = parseFloat(EnvOpticalRxNoSignalDBm, DefaultOpticalRxNoSignalDBm)
	opticalRxCriticalDBm = parseFloat(EnvOpticalRxCriticalDBm, DefaultOpticalRxCriticalDBm)
	opticalRxWarningDBm = parseFloat(EnvOpticalRxWarningDBm, DefaultOpticalRxWarningDBm)
	opticalRxOverloadDBm = parseFloat(EnvOpticalRxOverloadDBm, DefaultOpticalRxOverloadDBm)
	logger.Info("Optical health thresholds (dBm)",
		zap.Float64("no_signal", opticalRxNoSignalDBm),
		zap.Float64("critical", opticalRxCriticalDBm),
		zap.Float64("warning", opticalRxWarningDBm),
		zap.Float64("overload", opticalRxOverloadDBm))
}

// loadServerConfig loads all server configuration
func loadServerConfig(addr string) (*serverConfig, error) {
	serverAddr = getEnv("SERVER_ADDR", addr)
	geniesBaseURL = getEnv("GENIEACS_BASE_URL", DefaultGenieACSURL)

	if err := loadNBIAuthConfig(); err != nil {
		return nil, err
	}

	if err := loadMiddlewareAuthConfig(); err != nil {
		return nil, err
	}

	if err := loadTrustedProxiesConfig(); err != nil {
		return nil, err
	}

	loadStaleThresholdConfig()
	loadOpticalThresholdConfig()

	return &serverConfig{
		corsOrigins: loadCORSConfig(),
		corsMaxAge:  loadCORSMaxAgeConfig(),
	}, nil
}

func runServer(addr string) error {
	// Load all configuration
	cfg, err := loadServerConfig(addr)
	if err != nil {
		return err
	}

	// Load rate limit config separately (needs to be used for middleware)
	cfg.rateLimitRequests, cfg.rateLimitWindow = loadRateLimitConfig()

	logger.Info("Starting server", zap.String("genieacs_url", geniesBaseURL))

	// Initialize circuit breaker for GenieACS NBI outbound calls.
	initBreaker(LoadBreakerConfigFromEnv(), logger)

	// Start worker pool for async task processing (setParameterValues, applyChanges, refreshWLAN)
	taskWorkerPool.Start()
	defer taskWorkerPool.Stop()

	// M-SEC-07: Periodic eviction of expired idempotency entries (every 10 min)
	idempEvictDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(10 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				defaultIdempotencyStore.Evict()
			case <-idempEvictDone:
				return
			}
		}
	}()
	defer close(idempEvictDone)

	// Fresh drain coordinator per server run so repeated runServer calls in
	// tests do not inherit a shutting-down state from a previous run.
	shutdownMgr = newShutdownManager(loadShutdownGracePeriod())

	// M-BUG-07: Periodic eviction of expired device cache entries (every 5 min)
	cacheEvictDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				deviceCacheInstance.evictExpired()
			case <-cacheEvictDone:
				return
			}
		}
	}()
	defer close(cacheEvictDone)

	// Register Prometheus collectors once at startup.
	registerMetrics()

	// router
	r := chi.NewRouter()
	// chi.RequestID generates the correlation ID; requestIDMiddleware bridges it into our
	// typed context key so WithRequestIDLogger(ctx) and error bodies can include it.
	// structuredLoggerMiddleware replaces chi's middleware.Logger so we can emit zap-structured
	// logs with request_id and skip noisy health/probe paths.
	r.Use(
		otelchi.Middleware("genieacs-relay"),
		middleware.RequestID,
		requestIDMiddleware,
		apiVersionHeadersMiddleware,
		structuredLoggerMiddleware,
		metricsMiddleware,
		auditMiddleware,
		sentryRecoverer,
	)
	r.Use(middleware.Timeout(60 * time.Second))
	// Pin every request to one immutable device-cache snapshot before any
	// handler runs, so an admin POST /cache/clear during an in-flight write
	// cannot expose half-new/half-old data.
	r.Use(cachePinMiddleware)
	// Apply rate limiting middleware
	rl := newRateLimiter(cfg.rateLimitRequests, cfg.rateLimitWindow)
	rl.StartCleanup() // Start background cleanup to prevent memory leaks
	defer rl.StopCleanup()
	r.Use(rateLimitMiddleware(rl))

	// Start auth attempt tracker cleanup for brute force protection
	authTracker.StartCleanup()
	defer authTracker.StopCleanup()
	r.Use(securityHeadersMiddleware)
	// Apply CORS middleware
	r.Use(corsMiddleware(cfg.corsOrigins, cfg.corsMaxAge))

	// Health check endpoints - intentionally outside authentication
	// This allows load balancers and monitoring systems to check service health
	// without requiring API credentials. It returns minimal info (status only).
	r.Get("/health", healthCheckHandler) // backwards-compat liveness alias
	r.Get("/healthz", healthzHandler)    // k8s liveness probe
	r.Get("/ready", readyzHandler)       // Fiber-convention readiness alias
	r.Get("/readyz", readyzHandler)      // k8s readiness probe with cached GenieACS ping

	// Version endpoint - build metadata exposed publicly for release verification.
	// Returns real ldflags-injected values when built via Docker CI pipeline,
	// or "dev"/"none"/"unknown" defaults when built locally without ldflags.
	r.Get("/version", versionHandler)

	// Prometheus metrics endpoint - unauthenticated per isp-adapter-standard §5.
	r.Handle("/metrics", metricsHandler())

	// Swagger documentation endpoint - also outside authentication
	// Allows developers to access API documentation without credentials
	r.Get("/swagger/*", httpSwagger.WrapHandler)

	r.Route("/api/v1/genieacs", func(r chi.Router) {
		// Dedicated internal NOC MCP route — isolated from shared AUTH_KEY
		// so go-gateway credentials cannot reach it.
		r.Group(func(r chi.Router) {
			r.Use(nocMCPAuthMiddleware)
			r.Get("/devices/{deviceID}/noc-summary", getDeviceNOCSummaryByIDHandler)
		})

		r.Group(func(r chi.Router) {
			// Apply API key authentication middleware if enabled
			if middlewareAuth {
				r.Use(apiKeyAuthMiddleware)
			}
			// Drain boundary first: once SIGTERM flips shutdownMgr, any
			// new write is rejected with 503 + the standard error envelope
			// before it can reach handlers or the idempotency store.
			// Admitted writes are tracked to completion by the tracker.
			r.Use(shutdownMiddleware(shutdownMgr))
			r.Use(inFlightTrackerMiddleware(shutdownMgr))
			// Idempotency middleware for write operations. Clients (billing-agent saga retries,
			// NATS redelivery) send X-Idempotency-Key; repeated keys replay the cached response
			// within the TTL window, preventing duplicate WLAN provisioning jobs. Concurrent
			// same-key requests coalesce onto the first execution; failed executions release
			// the key so retries genuinely re-dispatch.
			r.Use(idempotencyMiddleware(defaultIdempotencyStore))
			r.Get("/ssid/{ip}", getSSIDByIPHandler)
			r.Get("/force"+"/ssid/{ip}", getSSIDByIPForceHandler)
			r.Post("/ssid/{ip}/refresh", refreshSSIDHandler)
			r.Get("/dhcp-client/{ip}", getDHCPClientByIPHandler)
			r.Post("/dhcp/{ip}/refresh", refreshDHCPHandler)
			r.Post("/cache/clear", clearCacheHandler)
			// CPE lifecycle operations (v2.1.0)
			r.Post("/reboot/{ip}", rebootDeviceHandler)
			r.Get("/optical/{ip}", getOpticalStatsHandler)
			// v2.2.0 — CPE lifecycle (factory reset, wake)
			r.Post("/factory-reset/{ip}", factoryResetDeviceHandler)
			r.Post("/wake/{ip}", wakeDeviceHandler)
			// v2.2.0 — read-side device inspection (status, wan, generic params)
			r.Get("/status/{ip}", getDeviceStatusHandler)
			r.Get("/wan/{ip}", getWanStatusHandler)
			r.Post("/params/{ip}", getGenericParamsHandler)
			// v2.2.0 — provisioning (PPPoE credentials, firmware, QoS, bridge mode)
			r.Put("/pppoe/{ip}", setPPPoECredentialsHandler)
			r.Post("/firmware/{ip}", firmwareUpgradeHandler)
			r.Put("/qos/{ip}", setQoSHandler)
			r.Put("/bridge-mode/{ip}", setBridgeModeHandler)
			// v2.2.0 — wifi inspection (M3, M7)
			r.Get("/wifi-clients/{ip}", getWifiClientsHandler)
			r.Get("/wifi-stats/{ip}", getWifiStatsHandler)
			// v2.2.0 — devices collection query (M4, M5)
			r.Get("/devices", listDevicesHandler)
			r.Get("/devices/search", searchDevicesHandler)
			// v2.2.0 — TR-069 diagnostics (M1, M2)
			r.Post("/diag/ping/{ip}", dispatchPingHandler)
			r.Post("/diag/traceroute/{ip}", dispatchTraceRouteHandler)
			// v2.2.0 Phase 4 — LOW priority self-service features (L1-L10)
			r.Put("/ntp/{ip}", setNTPHandler)
			r.Put("/admin-password/{ip}", setAdminPasswordHandler)
			r.Put("/dmz/{ip}", setDMZHandler)
			r.Put("/ddns/{ip}", setDDNSHandler)
			r.Put("/port-forwarding/{ip}", setPortForwardingHandler)
			r.Put("/static-dhcp/{ip}", setStaticDHCPHandler)
			r.Put("/wifi-schedule/{ip}", setWifiScheduleHandler)
			r.Put("/mac-filter/{ip}", setMACFilterHandler)
			r.Put("/tags/{ip}", setTagsHandler)
			r.Get("/presets/{name}", getPresetHandler)
			r.Put("/presets/{name}", putPresetHandler)
			r.Delete("/presets/{name}", deletePresetHandler)
			// Device capability and WLAN management endpoints
			r.Get("/capability/{ip}", getDeviceCapabilityHandler)
			r.Get("/wlan/available/{ip}", getAvailableWLANHandler)
			r.Post("/wlan/create/{wlan}/{ip}", createWLANHandler)
			r.Put("/wlan/update/{wlan}/{ip}", updateWLANHandler)
			r.Put("/wlan/enable/{wlan}/{ip}", enableWLANHandler)
			r.Delete("/wlan/delete/{wlan}/{ip}", deleteWLANHandler)
			r.Put("/wlan/optimize/{wlan}/{ip}", optimizeWLANHandler)
		})
	})

	// server
	server := newHTTPServer(serverAddr, r)

	// start server
	serverErr := make(chan error, 1)
	go func() {
		logger.Info("Server listening", zap.String("address", server.Addr))
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	// graceful shutdown. shutdownNotify is a package-level seam so tests can
	// trigger a deterministic drain without relying on process signals
	// (self-sent SIGINT/SIGTERM are not deliverable on Windows). Production
	// behavior is unchanged: it registers on the real OS signal channel.
	quit, stopNotify := shutdownNotify()
	defer stopNotify()

	select {
	case err := <-serverErr:
		return err
	case <-quit:
		logger.Info("Shutdown signal received, starting graceful shutdown...")

		// Phase 1 — stop admitting new write work. Reads and health probes
		// stay available while in-flight writes finish.
		shutdownMgr.BeginShutdown()

		// Phase 2 — wait for accepted writes to complete, capped by the
		// grace period. Requests finishing now return their real result.
		drained := shutdownMgr.Wait()
		if !drained {
			logger.Warn("Grace period expired before all writes drained; "+
				"outstanding requests will be terminated with 503",
				zap.Int64("active_writes", shutdownMgr.ActiveCount()))
		}

		// Phase 3 — stop the HTTP listener and drain any remaining
		// connections. The outer timeout exceeds the grace period on
		// purpose so Wait(), not Shutdown(), owns the write-drain deadline.
		ctx, cancel := context.WithTimeout(context.Background(), shutdownMgr.gracePeriod+5*time.Second)
		defer cancel()

		if err := serverShutdown(ctx, server); err != nil {
			return err
		}

		// Phase 4 — let queued asynchronous TR-069 tasks flush. Stop closes
		// the queue and waits for workers; tasks already dequeued run to
		// completion (each bounded by WorkerTaskTimeout).
		taskWorkerPool.Stop()

		logger.Info("Server exited properly", zap.Bool("writes_drained", drained))
		return nil
	}
}
