package ads

import "time"

// Load and health thresholds in one place, so they are easy to find and tune.
// Measured per-notification router costs stay with the guard in health_router.go.

// Router guard: a subscribe never leaves the router less than its reserve.
const (
	// routerReserveMin is the least memory a subscribe leaves the router.
	routerReserveMin = 128 << 10
	// routerReserveDiv sets the reserve to 1/routerReserveDiv of the router, if above the minimum.
	routerReserveDiv = 10
	// routerLowDiv warns while subscriptions run below 1/routerLowDiv of the router free.
	routerLowDiv = 4
)

// routerReserve is the memory a subscribe must leave free on a router of maxMem bytes.
func routerReserve(maxMem uint32) int64 {
	return max(int64(maxMem)/routerReserveDiv, routerReserveMin)
}

// Delivery rate check.
const (
	// deliveryCheckWindow is how much delivery each rate check looks back on.
	deliveryCheckWindow = 30 * time.Second
	// deliverySlowFactor is how much slower than expected counts as not keeping up.
	deliverySlowFactor = 3
)

// Orphan handles: what dispatch tells the subs table.
const (
	// orphanReportEvery is how often one unknown handle is reported while it streams.
	orphanReportEvery = 5 * time.Second
	// orphanSeenMax is when the report record drops its old entries.
	orphanSeenMax = 1024
)

// Heartbeat and recovery.
const (
	defaultHeartbeatInterval = 2 * time.Second
	defaultHeartbeatMissed   = 5

	// heartbeatFailuresBeforeReconnect is the silent windows, with no frame on either socket,
	// before the transport is blamed: retries on a dead link starve TCP keepalive. Two is ~20-30s.
	heartbeatFailuresBeforeReconnect = 2

	// maxHeartbeatRecoveryBackoff caps the wait between failing recoveries on a PLC without sum
	// commands, where each attempt re-subscribes everything (up to ~1,500 requests).
	maxHeartbeatRecoveryBackoff = 5 * time.Minute
	// sumRecoveryBackoff is the cap where sum commands make an attempt a few
	// requests, so a recovery is never more than this away.
	sumRecoveryBackoff = 30 * time.Second

	// maxFailureBackoffShift bounds the doubling at base * 64, so the shift itself
	// can never run off into a nonsense window if failures keep counting up.
	maxFailureBackoffShift = 6

	// flappingAfter is how many recoveries in a row without a stable stretch mean the
	// PLC cannot carry the subscription set, rather than having lost it once.
	flappingAfter = 3
)
