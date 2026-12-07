package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const maxRuntimeConfigBytes = 64 << 10

const (
	runtimeConfigSourceDefault = "default"
	runtimeConfigSourcePrimary = "primary"
	runtimeConfigSourceBackup  = "backup"
)

type runtimeSettings struct {
	DefaultUpstream              string `json:"default_upstream"`
	AllowedUpstreams             string `json:"allowed_upstreams"`
	AllowUnsigned                bool   `json:"allow_unsigned_targets"`
	PassClientIP                 bool   `json:"pass_client_ip"`
	DisableCache                 bool   `json:"disable_cache"`
	RewriteMaxBytes              int64  `json:"rewrite_max_bytes"`
	DNSCacheTTLSeconds           int64  `json:"dns_cache_ttl_seconds"`
	DialTimeoutSeconds           int64  `json:"dial_timeout_seconds"`
	ResponseHeaderTimeoutSeconds int64  `json:"response_header_timeout_seconds"`
	MaxConcurrentRequests        int    `json:"max_concurrent_requests"`
	MaxConcurrentPerIP           int    `json:"max_concurrent_per_ip"`
	MaxDownloadMbitPerIP         int64  `json:"max_download_mbps_per_ip"`
	UpstreamIPMode               string `json:"upstream_ip_mode,omitempty"`
	ImageCacheEnabled            bool   `json:"image_cache_enabled,omitempty"`
	ImageCacheMaxMB              int    `json:"image_cache_max_mb,omitempty"`
	ImageCacheTTLSeconds         int    `json:"image_cache_ttl_seconds,omitempty"`
	RedirectMode                 string `json:"redirect_mode,omitempty"`
	RedirectRules                string `json:"redirect_rules,omitempty"`
}

type runtimeSettingsView struct {
	runtimeSettings
	PublicBaseURL  string `json:"public_base_url"`
	HotReload      bool   `json:"hot_reload"`
	RestartOnSave  bool   `json:"restart_on_save"`
	RestartPending bool   `json:"restart_pending"`
	// Revision is a deterministic SHA-256 over the canonical settings. It is
	// recomputed identically from the persisted file on restart, so the admin
	// view, the on-disk contents and the audit trail can be correlated.
	Revision string `json:"revision"`
	// ConfigSource reports where the currently effective settings came from.
	// "backup" plus RolledBack=true tells operators that the primary file was
	// corrupt or failed verification at startup.
	ConfigSource string `json:"config_source"`
	RolledBack   bool   `json:"rolled_back"`
}

type runtimeConfigManager struct {
	mu         sync.Mutex
	path       string
	current    runtimeSettings
	public     string
	restart    bool
	onApply    func(Config)
	revision   string
	source     string
	rolledBack bool
	// writeFile is the atomic file writer used for persistence. Production uses
	// writePrivateFileAtomic; tests swap it to inject write failures
	// deterministically across platforms (permission bits are meaningless on
	// Windows).
	writeFile func(path string, data []byte) error
}

func resolveRuntimeConfigPath(configured, databasePath string) string {
	path := strings.TrimSpace(configured)
	if path == "" && databasePath != "" && databasePath != ":memory:" {
		path = filepath.Join(filepath.Dir(databasePath), "runtime-config.json")
	}
	if path == "" {
		return ""
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return ""
	}
	return absolute
}

func (a *adminServer) handleRuntimeConfig(w http.ResponseWriter, r *http.Request, session adminSession) {
	if a.gateway.runtime == nil {
		a.writeError(w, http.StatusServiceUnavailable, "runtime configuration unavailable")
		return
	}
	switch r.Method {
	case http.MethodGet:
		a.writeJSON(w, http.StatusOK, a.gateway.runtime.View(a.gateway.restarting.Load()))
	case http.MethodPut:
		if !sameOriginRequest(r) {
			a.writeError(w, http.StatusForbidden, "same-origin request required")
			return
		}
		if a.gateway.restarting.Load() {
			a.writeError(w, http.StatusConflict, "configuration restart is already pending")
			return
		}
		var settings runtimeSettings
		if err := decodeAdminJSON(w, r, &settings); err != nil {
			a.writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		view, err := a.gateway.SaveRuntimeConfig(settings, func(view runtimeSettingsView) {
			// Emit the success audit row while the manager lock is still held. Because
			// the audit insert uses its own short-lived context rather than the
			// request context, cancellation of a slow HTTP client cannot abort the
			// record and leave the committed save unaudited. Concurrent saves therefore
			// log in commit order and the newest row matches the bytes that are live.
			detail := fmt.Sprintf("requested_by=%s mode=hot_reload revision=%s source=%s public_proxy=%t pass_client_ip=%t disable_cache=%t concurrency=%d/%d download_mbps_per_ip=%d", session.Username, view.Revision, view.ConfigSource, view.AllowUnsigned, view.PassClientIP, view.DisableCache, view.MaxConcurrentRequests, view.MaxConcurrentPerIP, view.MaxDownloadMbitPerIP)
			auditCtx, cancelAudit := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelAudit()
			a.store.RecordAudit(auditCtx, auditEntry{
				Username: session.Username, ClientIP: adminClientIP(r, a.trustProxy, a.trustedProxyCIDRs...),
				Action: "system.configuration", Resource: "runtime", Detail: detail, Success: true,
			})
		})
		if err != nil {
			a.auditRequest(r, "system.configuration", "runtime", err.Error(), false)
			a.writeError(w, http.StatusBadRequest, "invalid runtime configuration")
			return
		}
		a.gateway.notifyClusterConfigChanged("")
		if !view.HotReload && view.RestartOnSave && a.gateway.restarting.CompareAndSwap(false, true) {
			view.RestartPending = true
			a.writeJSON(w, http.StatusAccepted, view)
			go func() {
				time.Sleep(900 * time.Millisecond)
				os.Exit(75)
			}()
			return
		}
		a.writeJSON(w, http.StatusOK, view)
	default:
		a.methodNotAllowed(w, http.MethodGet+", "+http.MethodPut)
	}
}

func newRuntimeConfigManager(cfg Config) *runtimeConfigManager {
	public := ""
	if cfg.PublicBaseURL != nil {
		public = cfg.PublicBaseURL.String()
	}
	current := runtimeSettingsFromConfig(cfg)
	revision, err := runtimeSettingsRevision(current)
	if err != nil {
		revision = ""
	}
	source := cfg.RuntimeConfigSource
	if source == "" {
		source = runtimeConfigSourceDefault
	}
	return &runtimeConfigManager{
		path: cfg.RuntimeConfigPath, current: current, public: public, restart: cfg.RestartOnConfigSave,
		revision: revision, source: source, rolledBack: cfg.RuntimeConfigRolledBack,
		writeFile: writePrivateFileAtomic,
	}
}

func (m *runtimeConfigManager) viewLocked(restartPending bool) runtimeSettingsView {
	view := runtimeSettingsView{
		runtimeSettings: m.current, PublicBaseURL: m.public, HotReload: m.onApply != nil,
		RestartOnSave: m.restart, RestartPending: restartPending, Revision: m.revision,
		ConfigSource: m.source, RolledBack: m.rolledBack,
	}
	if view.ConfigSource == "" {
		view.ConfigSource = runtimeConfigSourceDefault
	}
	return view
}

func (m *runtimeConfigManager) View(restartPending bool) runtimeSettingsView {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.viewLocked(restartPending)
}

// commitRuntimeSettings is the shared atomic commit path used by the admin save.
// The caller (SaveRuntimeConfig) already holds Gateway.runtimeApplyMu, so all
// other live applications are excluded. disk write, in-memory swap, live apply
// and the optional audit hook happen as one serialized step:
//
//  1. Validate and canonicalize the request without mutating any live state.
//  2. Persist the previous good file as .backup, then write the new primary
//     file via atomic rename. Concurrent saves serialize on the manager lock,
//     so the final on-disk bytes belong to the last successful save.
//  3. Only after both disk writes succeed, swap the in-memory settings and
//     invoke apply to publish the live snapshot and gate objects.
//  4. The optional onCommit hook (the audit row) runs inside the same lock.
//
// Any failure before step 3 returns an error and leaves disk, memory, live
// traffic and the audit trail untouched: memory and disk cannot diverge.
func (m *runtimeConfigManager) commitRuntimeSettings(settings runtimeSettings, apply func(Config), onCommit func(runtimeSettingsView)) (runtimeSettingsView, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.path == "" || !filepath.IsAbs(m.path) {
		return runtimeSettingsView{}, errors.New("runtime configuration path is unavailable")
	}
	normalized, canonical, err := applyRuntimeSettings(Config{}, settings)
	if err != nil {
		return runtimeSettingsView{}, err
	}
	revision, err := runtimeSettingsRevision(canonical)
	if err != nil {
		return runtimeSettingsView{}, err
	}
	currentData, err := json.MarshalIndent(m.current, "", "  ")
	if err != nil {
		return runtimeSettingsView{}, err
	}
	nextData, err := json.MarshalIndent(canonical, "", "  ")
	if err != nil {
		return runtimeSettingsView{}, err
	}
	if err := m.writeFileAtomic(m.path+".backup", append(currentData, '\n')); err != nil {
		return runtimeSettingsView{}, fmt.Errorf("backup runtime configuration: %w", err)
	}
	if err := m.writeFileAtomic(m.path, append(nextData, '\n')); err != nil {
		// The primary file was not replaced; put the backup back to the last
		// committed content so a later restart does not read a stale .backup.
		if restoreErr := m.restoreBackupToCommitted(); restoreErr != nil {
			log.Printf("runtime configuration backup restore after failed save error=%v", restoreErr)
		}
		return runtimeSettingsView{}, fmt.Errorf("save runtime configuration: %w", err)
	}
	// Disk is now durable; from this point the save is committed and every
	// observable view must reflect it consistently.
	m.current = canonical
	m.revision = revision
	m.source = runtimeConfigSourcePrimary
	m.rolledBack = false
	if apply != nil {
		apply(normalized)
	}
	view := m.viewLocked(false)
	if onCommit != nil {
		onCommit(view)
	}
	return view, nil
}

// Save commits settings through the manager alone (disk plus in-memory view).
// It deliberately does not call onApply: applying to live traffic while holding
// m.mu would invert the Gateway's runtimeApplyMu -> m.mu lock order and risk a
// deadlock. Live callers use Gateway.SaveRuntimeConfig, which applies under a
// single lock that covers both.
func (m *runtimeConfigManager) Save(settings runtimeSettings) (runtimeSettingsView, error) {
	return m.commitRuntimeSettings(settings, nil, nil)
}

// writeFileAtomic performs the manager's durability write, defaulting to
// writePrivateFileAtomic. Tests override the manager's writeFile to force a
// deterministic failure on the primary path.
func (m *runtimeConfigManager) writeFileAtomic(path string, data []byte) error {
	if m.writeFile != nil {
		return m.writeFile(path, data)
	}
	return writePrivateFileAtomic(path, data)
}

// restoreBackupToCommitted rewrites the backup file from the in-memory committed
// settings. It is called when the primary write fails after the backup was
// already replaced, so a restart still falls back to the last good content.
func (m *runtimeConfigManager) restoreBackupToCommitted() error {
	if m.path == "" {
		return nil
	}
	data, err := json.MarshalIndent(m.current, "", "  ")
	if err != nil {
		return err
	}
	return m.writeFileAtomic(m.path+".backup", append(data, '\n'))
}

// runtimeSettingsRevision returns a stable SHA-256 over the canonical settings
// JSON. Both the persisted file and the audit entry use the same canonical
// encoding, so a revision uniquely identifies one committed save.
func runtimeSettingsRevision(settings runtimeSettings) (string, error) {
	data, err := json.Marshal(settings)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func runtimeSettingsFromConfig(cfg Config) runtimeSettings {
	defaultUpstream := ""
	if cfg.DefaultUpstream != nil {
		defaultUpstream = cfg.DefaultUpstream.String()
	}
	allowed := strings.TrimSpace(cfg.AllowedUpstreamsRaw)
	if allowed == "" && len(cfg.AllowedUpstreams) > 0 {
		allowed = formatTargetPatterns(cfg.AllowedUpstreams, cfg.DefaultUpstream)
	}
	return runtimeSettings{
		DefaultUpstream:              defaultUpstream,
		AllowedUpstreams:             allowed,
		AllowUnsigned:                cfg.AllowUnsigned,
		PassClientIP:                 cfg.PassClientIP,
		DisableCache:                 cfg.DisableCache,
		RewriteMaxBytes:              cfg.RewriteMaxBytes,
		DNSCacheTTLSeconds:           int64(cfg.DNSCacheTTL / time.Second),
		DialTimeoutSeconds:           int64(cfg.DialTimeout / time.Second),
		ResponseHeaderTimeoutSeconds: int64(cfg.ResponseTimeout / time.Second),
		MaxConcurrentRequests:        cfg.MaxConcurrent,
		MaxConcurrentPerIP:           cfg.MaxConcurrentPerIP,
		MaxDownloadMbitPerIP:         bytesToMegabits(cfg.MaxDownloadBPSPerIP),
		UpstreamIPMode:               upstreamIPModeOrAuto(cfg.UpstreamIPMode),
		ImageCacheEnabled:            cfg.ImageCacheEnabled,
		ImageCacheMaxMB:              nonZeroInt(cfg.ImageCacheMaxMB, defaultImageCacheMaxMB),
		ImageCacheTTLSeconds:         nonZeroInt(cfg.ImageCacheTTLSeconds, defaultImageCacheTTLSeconds),
		RedirectMode:                 redirectModeOrProxy(cfg.RedirectMode),
		RedirectRules:                strings.TrimSpace(cfg.RedirectRules),
	}
}

func nonZeroInt(v, fallback int) int {
	if v > 0 {
		return v
	}
	return fallback
}

func redirectModeOrProxy(raw string) string {
	if norm, ok := normalizeRedirectMode(raw); ok {
		return norm
	}
	return redirectModeProxy
}

func upstreamIPModeOrAuto(raw string) string {
	if normalized, ok := normalizeUpstreamIPMode(raw); ok {
		return normalized
	}
	return upstreamIPAuto
}

func applyRuntimeSettings(base Config, settings runtimeSettings) (Config, runtimeSettings, error) {
	settings.DefaultUpstream = strings.TrimSpace(settings.DefaultUpstream)
	settings.AllowedUpstreams = strings.TrimSpace(settings.AllowedUpstreams)
	if len(settings.DefaultUpstream) > 2048 || len(settings.AllowedUpstreams) > 8192 {
		return Config{}, runtimeSettings{}, errors.New("upstream configuration is too long")
	}
	var defaultUpstream *url.URL
	var err error
	if settings.DefaultUpstream != "" {
		defaultUpstream, err = parseHTTPURL(settings.DefaultUpstream)
		if err != nil || defaultUpstream.RawQuery != "" || defaultUpstream.Fragment != "" || strings.Contains(defaultUpstream.Path, "..") {
			return Config{}, runtimeSettings{}, errors.New("default upstream must be an HTTP/HTTPS origin without query or fragment")
		}
		defaultUpstream.Path = strings.TrimRight(defaultUpstream.Path, "/")
		settings.DefaultUpstream = defaultUpstream.String()
	}
	patterns, err := parseTargetPatterns(settings.AllowedUpstreams)
	if err != nil {
		return Config{}, runtimeSettings{}, fmt.Errorf("allowed upstreams: %w", err)
	}
	if defaultUpstream != nil {
		patterns = append(patterns, patternFromURL(defaultUpstream))
	}
	if settings.RewriteMaxBytes < 1024 || settings.RewriteMaxBytes > 64<<20 {
		return Config{}, runtimeSettings{}, errors.New("rewrite limit must be between 1 KiB and 64 MiB")
	}
	if settings.DNSCacheTTLSeconds < 1 || settings.DNSCacheTTLSeconds > 3600 {
		return Config{}, runtimeSettings{}, errors.New("DNS cache TTL must be between 1 and 3600 seconds")
	}
	if settings.DialTimeoutSeconds < 1 || settings.DialTimeoutSeconds > 120 {
		return Config{}, runtimeSettings{}, errors.New("dial timeout must be between 1 and 120 seconds")
	}
	if settings.ResponseHeaderTimeoutSeconds < 1 || settings.ResponseHeaderTimeoutSeconds > 600 {
		return Config{}, runtimeSettings{}, errors.New("response timeout must be between 1 and 600 seconds")
	}
	if settings.MaxConcurrentRequests < 1 || settings.MaxConcurrentRequests > 4096 {
		return Config{}, runtimeSettings{}, errors.New("global concurrency must be between 1 and 4096")
	}
	if settings.MaxConcurrentPerIP < 1 || settings.MaxConcurrentPerIP > settings.MaxConcurrentRequests {
		return Config{}, runtimeSettings{}, errors.New("per-IP concurrency must not exceed global concurrency")
	}
	if settings.MaxDownloadMbitPerIP < 0 || settings.MaxDownloadMbitPerIP > 100000 {
		return Config{}, runtimeSettings{}, errors.New("per-IP download limit must be between 0 and 100000 Mbps")
	}
	ipMode, ipModeOK := normalizeUpstreamIPMode(settings.UpstreamIPMode)
	if !ipModeOK {
		return Config{}, runtimeSettings{}, errors.New("upstream IP mode must be auto, ipv4_first, ipv4_only, ipv6_first, or ipv6_only")
	}
	imgMaxMB := settings.ImageCacheMaxMB
	if imgMaxMB == 0 {
		imgMaxMB = defaultImageCacheMaxMB
	}
	if imgMaxMB < 16 || imgMaxMB > 4096 {
		return Config{}, runtimeSettings{}, errors.New("image cache max MB must be between 16 and 4096")
	}
	imgTTL := settings.ImageCacheTTLSeconds
	if imgTTL == 0 {
		imgTTL = defaultImageCacheTTLSeconds
	}
	if imgTTL < 60 || imgTTL > 604800 {
		return Config{}, runtimeSettings{}, errors.New("image cache TTL must be between 60 and 604800 seconds")
	}
	redirMode, redirOK := normalizeRedirectMode(settings.RedirectMode)
	if !redirOK {
		return Config{}, runtimeSettings{}, errors.New("redirect_mode must be proxy, direct_matched, or direct_all")
	}
	_, redirRules, redirErr := validateRedirectRules(settings.RedirectRules)
	if redirErr != nil {
		return Config{}, runtimeSettings{}, redirErr
	}
	base.DefaultUpstream = defaultUpstream
	base.AllowedUpstreamsRaw = settings.AllowedUpstreams
	base.AllowedUpstreams = patterns
	base.AllowUnsigned = settings.AllowUnsigned
	base.PassClientIP = settings.PassClientIP
	base.DisableCache = settings.DisableCache
	base.RewriteMaxBytes = settings.RewriteMaxBytes
	base.DNSCacheTTL = time.Duration(settings.DNSCacheTTLSeconds) * time.Second
	base.DialTimeout = time.Duration(settings.DialTimeoutSeconds) * time.Second
	base.ResponseTimeout = time.Duration(settings.ResponseHeaderTimeoutSeconds) * time.Second
	base.MaxConcurrent = settings.MaxConcurrentRequests
	base.MaxConcurrentPerIP = settings.MaxConcurrentPerIP
	base.MaxDownloadBPSPerIP = megabitsToBytes(settings.MaxDownloadMbitPerIP)
	base.UpstreamIPMode = ipMode
	base.ImageCacheEnabled = settings.ImageCacheEnabled
	base.ImageCacheMaxMB = imgMaxMB
	base.ImageCacheTTLSeconds = imgTTL
	base.RedirectMode = redirMode
	base.RedirectRules = redirRules
	return base, runtimeSettingsFromConfig(base), nil
}

// loadRuntimeConfigWithFallback loads the persisted runtime configuration at
// startup. The primary file is only trusted when it parses strictly (no unknown
// fields, no trailing data, within the size limit) and passes validation through
// applyRuntimeSettings. Otherwise the .backup file written by the last successful
// save is used and the rollback is recorded on the Config so the admin view can
// surface it.
func loadRuntimeConfigWithFallback(base Config) Config {
	if base.RuntimeConfigPath == "" || !filepath.IsAbs(base.RuntimeConfigPath) {
		return base
	}
	type candidate struct {
		path   string
		source string
	}
	candidates := []candidate{
		{path: base.RuntimeConfigPath, source: runtimeConfigSourcePrimary},
		{path: base.RuntimeConfigPath + ".backup", source: runtimeConfigSourceBackup},
	}
	for _, item := range candidates {
		settings, err := readRuntimeSettings(item.path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			log.Printf("runtime configuration ignored path=%s error=%v", item.path, err)
			continue
		}
		configured, canonical, err := applyRuntimeSettings(base, settings)
		if err != nil {
			log.Printf("runtime configuration rejected path=%s error=%v", item.path, err)
			continue
		}
		revision, err := runtimeSettingsRevision(canonical)
		if err != nil {
			log.Printf("runtime configuration revision failed path=%s error=%v", item.path, err)
			continue
		}
		configured.RuntimeConfigSource = item.source
		configured.RuntimeConfigRevision = revision
		configured.RuntimeConfigRolledBack = item.source == runtimeConfigSourceBackup
		if item.source == runtimeConfigSourceBackup {
			log.Printf("runtime configuration rolled back to %s", item.path)
		}
		return configured
	}
	if _, err := os.Stat(base.RuntimeConfigPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("runtime configuration unavailable path=%s error=%v", base.RuntimeConfigPath, err)
	}
	base.RuntimeConfigSource = runtimeConfigSourceDefault
	base.RuntimeConfigRolledBack = false
	return base
}

func readRuntimeSettings(path string) (runtimeSettings, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return runtimeSettings{}, err
	}
	if len(data) > maxRuntimeConfigBytes {
		return runtimeSettings{}, errors.New("runtime configuration exceeds size limit")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var settings runtimeSettings
	if err := decoder.Decode(&settings); err != nil {
		return runtimeSettings{}, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return runtimeSettings{}, errors.New("runtime configuration contains trailing data")
	}
	return settings, nil
}

func writePrivateFileAtomic(path string, data []byte) error {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	file, err := os.CreateTemp(directory, ".runtime-config-*")
	if err != nil {
		return err
	}
	temporary := file.Name()
	keep := false
	defer func() {
		_ = file.Close()
		if !keep {
			_ = os.Remove(temporary)
		}
	}()
	if err := file.Chmod(0o600); err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		return err
	}
	keep = true
	return nil
}

func formatTargetPatterns(patterns []TargetPattern, defaultUpstream *url.URL) string {
	defaultPattern := TargetPattern{}
	if defaultUpstream != nil {
		defaultPattern = patternFromURL(defaultUpstream)
	}
	values := make([]string, 0, len(patterns))
	for _, pattern := range patterns {
		if defaultUpstream != nil && pattern == defaultPattern {
			continue
		}
		host := pattern.Host
		if pattern.Wildcard {
			host = "*." + host
		}
		if strings.Contains(host, ":") {
			host = "[" + host + "]"
		}
		if pattern.Port != "" {
			host += ":" + pattern.Port
		}
		values = append(values, host)
	}
	return strings.Join(values, ",")
}
