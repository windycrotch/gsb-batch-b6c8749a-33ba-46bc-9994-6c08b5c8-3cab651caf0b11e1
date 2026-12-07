package server

import (
	"encoding/json"
	"net/http"
	"slices"
	"time"

	"github.com/go-chi/chi/v5"
	dto "github.com/prometheus/client_model/go"
	"github.com/woozymasta/metricz-exporter/internal/config"
	"github.com/woozymasta/metricz-exporter/internal/storage"
)

type publicStatusData struct {
	Values map[string]float64             `json:"values"`
	Labels map[string]map[string][]string `json:"labels"`
}

// HandleStatusSingle returns public status for a single instance.
func (h *Handler) HandleStatusSingle(w http.ResponseWriter, r *http.Request) {
	instanceID := chi.URLParam(r, "instance_id")
	h.serveStatusRequest(w, instanceID, false)
}

// HandleStatusFull returns public status for all instances.
func (h *Handler) HandleStatusFull(w http.ResponseWriter, _ *http.Request) {
	h.serveStatusRequest(w, "all", true)
}

func (h *Handler) serveStatusRequest(w http.ResponseWriter, cacheKey string, isAll bool) {
	if !h.cfg.App.Public.Enabled {
		http.Error(w, "Not Found", http.StatusNotFound)
		return
	}

	// CORS
	if h.cfg.App.Public.PublicCORS {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
	}

	now := time.Now()

	// Take a snapshot and evaluate staleness with the SAME predicate the
	// Prometheus collector uses. This must happen before any cache lookup so a
	// valid-but-stale cached JSON payload can never bypass the expiry decision.
	states := h.store.GetInstanceStates()

	var targetIDs []string
	if isAll {
		targetIDs = make([]string, 0, len(states))
		for id := range states {
			targetIDs = append(targetIDs, id)
		}
	} else {
		if _, exists := states[cacheKey]; !exists {
			http.Error(w, "Instance not found", http.StatusNotFound)
			return
		}
		targetIDs = []string{cacheKey}
	}

	staleByID := make(map[string]bool, len(targetIDs))
	for _, id := range targetIDs {
		state := states[id]
		staleByID[id] = storage.IsInstanceStale(&state, h.cfg.App.Stale, now)
	}

	// Cache Check. A cached response is served only when it is within its TTL
	// AND none of the instances covered by this key are currently stale. The
	// cache therefore cannot hide an expired instance's old JSON. Any other
	// case (no entry, expired TTL, stale data) falls through to a fresh render
	// and is reported as X-Cache: MISS.
	if item, ok := h.publicCache.Load(cacheKey); ok {
		cacheItem := item.(*publicCacheItem)
		if now.Before(cacheItem.expiresAt) && !anyStale(staleByID) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Cache", "HIT")
			_, _ = w.Write(cacheItem.response)
			return
		}
	}

	// Build the response from the live snapshot, applying the shared staleness
	// decision to the public projection as well.
	var body []byte
	var err error

	if isAll {
		resp := make(map[string]*publicStatusData, len(states))
		for id, state := range states {
			resp[id] = collectPublicData(&state, h.cfg.PublicExport, staleByID[id])
		}
		body, err = json.Marshal(resp)
	} else {
		state := states[cacheKey]
		data := collectPublicData(&state, h.cfg.PublicExport, staleByID[cacheKey])
		body, err = json.Marshal(data)
	}

	if err != nil {
		http.Error(w, "JSON error", http.StatusInternalServerError)
		return
	}

	// Refresh the cache with the freshly rendered (staleness-aware) payload.
	h.publicCache.Store(cacheKey, &publicCacheItem{
		response:  body,
		expiresAt: now.Add(h.cfg.App.Public.PublicCacheTTL.ToDuration()),
	})

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Cache", "MISS")
	_, _ = w.Write(body)
}

// anyStale reports whether any of the target instances is stale.
func anyStale(staleByID map[string]bool) bool {
	for _, stale := range staleByID {
		if stale {
			return true
		}
	}
	return false
}

// collectPublicData helper transforms internal state to clean JSON structure based on config allow-list.
//
// When stale is true the ingested (push) view is converged with the Prometheus
// collector: all ingested families except dayz_metricz_status are suppressed
// (their old values must not be exported), and dayz_metricz_status is rendered
// with value 0 while its labels are preserved. Independently polled families
// (A2S/RCon) are still merged because the exporter refreshes them itself.
func collectPublicData(state *storage.InstanceState, cfg config.PublicExportConfig, stale bool) *publicStatusData {
	out := &publicStatusData{
		Values: make(map[string]float64),
		Labels: make(map[string]map[string][]string),
	}

	// Maps for fast lookup
	wantValues := make(map[string]bool, len(cfg.Values))
	for _, v := range cfg.Values {
		wantValues[v] = true
	}

	wantLabels := make(map[string]bool, len(cfg.Labels))
	for _, l := range cfg.Labels {
		wantLabels[l] = true
	}

	processFamilies := func(families map[string]*dto.MetricFamily, forceZero bool) {
		for name, mf := range families {
			if mf == nil || len(mf.Metric) == 0 {
				continue
			}

			// Values: sum across all samples in the family
			if wantValues[name] {
				var sum float64
				for _, m := range mf.Metric {
					if m == nil {
						continue
					}
					if forceZero {
						// Stale status: the old sample value is replaced by 0.
						continue
					}
					if m.Gauge != nil {
						sum += m.Gauge.GetValue()
					} else if m.Counter != nil {
						sum += m.Counter.GetValue()
					}
				}
				out.Values[name] = sum
			}

			// Labels: collect unique values per label key across all samples
			if wantLabels[name] {
				// labelKey -> set(value)
				sets := make(map[string]map[string]struct{})
				for _, m := range mf.Metric {
					if m == nil {
						continue
					}
					for _, lp := range m.Label {
						if lp == nil {
							continue
						}
						k := lp.GetName()
						if k == "" || slices.Contains(cfg.LabelsExclude, k) {
							continue
						}
						v := lp.GetValue()
						if _, ok := sets[k]; !ok {
							sets[k] = make(map[string]struct{})
						}
						sets[k][v] = struct{}{}
					}
				}

				kv := make(map[string][]string, len(sets))
				for k, set := range sets {
					vals := make([]string, 0, len(set))
					for v := range set {
						vals = append(vals, v)
					}
					slices.Sort(vals)
					kv[k] = vals
				}
				out.Labels[name] = kv
			}
		}
	}

	// Merge independently polled sources (their freshness is managed by the
	// poller, not by the push staleness window).
	if state.PolledFamilies != nil {
		processFamilies(state.PolledFamilies, false)
	}
	if state.A2SFamilies != nil {
		processFamilies(state.A2SFamilies, false)
	}
	if state.RConFamilies != nil {
		processFamilies(state.RConFamilies, false)
	}

	// Ingested (push) source, gated by the shared staleness decision.
	switch {
	case stale:
		// Converge with /metrics: expose dayz_metricz_status forced to 0 and
		// suppress every other ingested family's stale values.
		if state.CachedStatusFamily != nil {
			processFamilies(map[string]*dto.MetricFamily{
				state.CachedStatusFamily.GetName(): state.CachedStatusFamily,
			}, true)
		}
	case state.IngestedFamilies != nil:
		processFamilies(state.IngestedFamilies, false)
	case state.CachedStatusFamily != nil:
		tmp := map[string]*dto.MetricFamily{
			state.CachedStatusFamily.GetName(): state.CachedStatusFamily,
		}
		processFamilies(tmp, false)
	}

	return out
}
