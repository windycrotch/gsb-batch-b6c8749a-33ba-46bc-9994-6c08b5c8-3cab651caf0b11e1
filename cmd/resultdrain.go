package cmd

import (
	"context"
	"log/slog"

	"github.com/jesseheady/technician/internal/budget"
	"github.com/jesseheady/technician/internal/check"
	"github.com/jesseheady/technician/internal/config"
	"github.com/jesseheady/technician/internal/metrics"
	"github.com/jesseheady/technician/internal/notify"
	"github.com/jesseheady/technician/internal/status"
)

// resultDrain applies one published check result to every downstream consumer:
// the status store, budget evaluation, webhook notifications, and the structured
// log line. It is the single seam through which a scheduler result reaches the
// outside world, so "one final result" in the scheduler means exactly one entry
// in the status page and at most one notification here.
type resultDrain struct {
	ctx      context.Context
	store    *status.Store
	notifier *notify.Manager
	budgets  []budget.Budget
	origin   *config.Origin
}

// process handles a single result. Results arrive only after a run has reached
// its final verdict (the scheduler discards cancelled runs), so there is no
// intermediate failure to filter out here.
func (d *resultDrain) process(result *check.Result) {
	d.store.Push(result)
	traceID, spanID := metrics.TraceCheckResult(d.ctx, result)
	d.notifier.HandleResult(d.ctx, result)
	d.notifier.HandleCertResult(d.ctx, result)

	if len(d.budgets) > 0 && !result.InfraError {
		for _, c := range budget.EvaluateAll(result, d.budgets) {
			metrics.RecordBudgetViolation(c.Check, c.Metric, c.Violated, d.origin)
			crossedThreshold := d.store.RecordBudgetCheck(c.Check, c.Metric, c.Violated)
			// Only send webhook when crossing the fail threshold
			if crossedThreshold {
				d.notifier.HandleBudgetViolation(d.ctx, c.Check, c.Metric, true)
			}
			if c.Violated {
				slog.Warn("Budget violation",
					"check", c.Check,
					"metric", c.Metric,
					"actual", c.Actual,
					"threshold", c.Threshold,
				)
			}
		}
	}

	level := slog.LevelInfo
	if !result.Success || result.Degraded {
		level = slog.LevelWarn
	}
	attrs := []any{
		"name", result.Name,
		"type", result.Type,
		"success", result.Success,
		"duration", result.Duration,
		"degraded", result.Degraded,
		"retries", result.Retries,
		"error", result.Error,
	}
	if d.origin != nil {
		attrs = append(attrs, "region", d.origin.ID)
	}
	// Stamp trace/span IDs when OTLP tracing is enabled so Loki logs
	// link to their trace (Loki↔Tempo correlation).
	if traceID != "" {
		attrs = append(attrs, "trace_id", traceID, "span_id", spanID)
	}
	slog.Log(d.ctx, level, "Check result", attrs...)
}
