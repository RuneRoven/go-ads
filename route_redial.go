package ads

import (
	"errors"
	"fmt"
	"time"
)

// routePhase is where a route step stands when it needs a fresh connection.
type routePhase int

const (
	routePhaseNone     routePhase = iota
	routePhaseProbe               // probing a route the PLC may already hold
	routePhaseActivate            // registered, waiting for the PLC to serve it
)

// errRouteRegistered is why Connect wants a fresh connection right after registering.
var errRouteRegistered = errors.New("route registered; the PLC may reset connections from a NetID it did not know")

// routeRedial is a route step asking the conn table for a fresh connection: the step
// never dials itself. Since starts the window the table caps; Free is not counted.
type routeRedial struct {
	Phase routePhase
	Since time.Time
	Free  bool // the reconnect right after a registration
	Err   error
}

func (e *routeRedial) Error() string {
	return fmt.Sprintf("route step needs a fresh connection: %v", e.Err)
}

func (e *routeRedial) Unwrap() error { return e.Err }

// routeResume tells a route step where its window stands after a redial.
// The zero value is a fresh step.
type routeResume struct {
	Phase    routePhase
	Deadline time.Time
}

func asRouteRedial(err error) (*routeRedial, bool) {
	var r *routeRedial
	if errors.As(err, &r) {
		return r, true
	}
	return nil, false
}

// routeWindow is the conn table's account of one probe or activation window.
type routeWindow struct {
	phase    routePhase
	redials  int
	deadline time.Time
}

// routeWindowBudget is how long a window of phase p may redial.
func routeWindowBudget(p routePhase, activation time.Duration) time.Duration {
	if p == routePhaseProbe {
		return routeProbeGrace
	}
	return activation
}

// redialWait is the pause before redial n (0-based) of phase p: it lets the PLC
// release the previous connection's slot.
func redialWait(p routePhase, n int) time.Duration {
	if p == routePhaseProbe {
		return routeProbeRetryDelay
	}
	return redialBackoff(n)
}
