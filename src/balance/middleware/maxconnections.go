package middleware

/**
 * maxconn.go - max connections middleware
 */

import (
	"errors"

	"github.com/yyyar/gobetween/core"
	"github.com/yyyar/gobetween/logging"
)

/**
 * MaxConnectionsMiddleware middleware
 * Filters out backends that have reached their max_connections limit.
 *
 * A backend's quota is considered occupied by both established connections
 * (ActiveConnections) and reservations taken between election and successful
 * backend dial (ReservedConnections). Counting reservations closes the race
 * window where concurrent dialing connections could all pass the filter
 * before any of them was counted as active.
 */
type MaxConnectionsMiddleware struct {
	Delegate core.Balancer
}

/**
 * Elect backend filtering out backends that have reached max connections
 */
func (b *MaxConnectionsMiddleware) Elect(ctx core.Context, backends []*core.Backend) (*core.Backend, error) {
	log := logging.For("balance/middleware/maxconn")

	eligible := make([]*core.Backend, 0, len(backends))

	for _, backend := range backends {
		// Skip backends that have reached their connection limit, including
		// slots reserved by connections still dialing the backend.
		occupied := backend.OccupiedSlots()
		if backend.MaxConnections > 0 && occupied >= uint(backend.MaxConnections) {
			log.Debug("Backend ", backend.Address(), " excluded: occupied slots (",
				occupied, ") >= max_connections (", backend.MaxConnections, ")")
			continue
		}
		eligible = append(eligible, backend)
	}

	if len(eligible) == 0 {
		return nil, errors.New("all backends have reached max connections limit")
	}

	return b.Delegate.Elect(ctx, eligible)
}
