package config

import "context"

// snapshotKey is an unexported context key; only WithSnapshot/SnapshotFrom touch it.
type snapshotKey struct{}

// WithSnapshot pins cfg as the one config generation every decision and downstream read of a request must use.
func WithSnapshot(ctx context.Context, cfg *Config) context.Context {
	if cfg == nil {
		return ctx
	}
	return context.WithValue(ctx, snapshotKey{}, cfg)
}

// SnapshotFrom returns the request-pinned config, or nil outside a pinned request.
func SnapshotFrom(ctx context.Context) *Config {
	cfg, _ := ctx.Value(snapshotKey{}).(*Config)
	return cfg
}
