package ads

import "slices"

// notifCheck watches the heartbeat and the cyclic subscriptions on each tick
// and names what it sees; the subs table decides what to do about a loss.
type notifCheck struct {
	lastBeats uint64
	quiet     int  // ticks without a beat
	silent    int  // silent windows in a row (Confirm)
	reported  bool // this loss episode was reported (Observe)

	state      string // Ok, Stale, OldDropped; "" until judged
	healthy    int    // healthy ticks in a row
	lastFirst  uint64 // the first beat's count at the last tick
	firstQuiet int    // ticks the first beat stayed quiet while the last flowed
}

// notifLook is what one tick needs from the subs machine.
type notifLook struct {
	beating bool              // a heartbeat is registered
	canary  bool              // the first beat, older than the subscriptions, is registered
	live    map[uint32]subKey // the bound subscriptions
	since   int               // ticks since the last recovery pass
	wait    int               // ticks a stall waits after a recovery
	allowed int               // quiet ticks that make a silent window
	confirm bool              // silence needs two windows in a row
}

// notifHealth says how the tick went for the recovery streak.
type notifHealth int

const (
	notifNoVerdict notifHealth = iota // no beat to judge by
	notifHealthy
	notifUnhealthy
)

// notifVerdict is one tick's finding.
type notifVerdict struct {
	lost    []subKey
	silence bool // the heartbeat went silent: every live subscription is lost
	// oldDropped: the first beat stopped while the last flows; the PLC dropped
	// its older registrations, the subscriptions with them.
	oldDropped bool
	health     notifHealth
}

// look judges one tick. A quiet beat means the client is gone, not the data:
// silence handles that, so a stall counts only while the beat moves.
func (c *notifCheck) look(snap beatSnapshot, in notifLook) notifVerdict {
	var v notifVerdict
	beatQuiet := in.beating && snap.Beats == c.lastBeats
	stalled := false
	for _, h := range snap.Stalled {
		if k, ok := in.live[h]; ok && !beatQuiet {
			stalled = true
			if in.since >= in.wait {
				v.lost = append(v.lost, k)
			}
		}
	}
	if !in.beating || len(in.live) == 0 {
		c.lastBeats, c.quiet = snap.Beats, 0
		return v
	}
	if snap.Beats != c.lastBeats {
		c.lastBeats, c.quiet, c.silent = snap.Beats, 0, 0
		v.health = notifHealthy
		if stalled {
			v.health = notifUnhealthy // the beat flows, the data does not
		}
		c.watchFirst(snap, in, &v)
		if len(v.lost) == 0 {
			c.reported = false
		}
		return v
	}
	v.health = notifUnhealthy
	c.quiet++
	if c.quiet < in.allowed {
		return v
	}
	c.quiet = 0
	c.silent++
	if in.confirm && c.silent < 2 {
		return v
	}
	c.silent = 0
	for _, k := range in.live {
		v.lost = append(v.lost, k)
	}
	slices.Sort(v.lost)
	v.lost, v.silence = slices.Compact(v.lost), true
	return v
}

// watchFirst runs while the last beat flows: a first beat quiet for a window
// means every registration older than the last beat is gone.
func (c *notifCheck) watchFirst(snap beatSnapshot, in notifLook, v *notifVerdict) {
	if !in.canary || snap.FirstBeats != c.lastFirst {
		c.lastFirst, c.firstQuiet = snap.FirstBeats, 0
		return
	}
	c.firstQuiet++
	if c.firstQuiet < in.allowed || len(v.lost) > 0 {
		return
	}
	c.firstQuiet = 0
	v.lost = v.lost[:0]
	for _, k := range in.live {
		v.lost = append(v.lost, k)
	}
	slices.Sort(v.lost)
	v.lost, v.oldDropped, v.health = slices.Compact(v.lost), true, notifUnhealthy
}

// value is what the check sees now. A loss holds until the beat flows with
// nothing lost, or a new connection starts over.
func (c *notifCheck) value() string {
	if c.state == "" {
		return "Unknown"
	}
	return c.state
}

// judge records what a tick found. Ok needs two windows of healthy ticks: a
// handle added again can only be judged stalled after a window.
func (c *notifCheck) judge(v notifVerdict, allowed int) {
	switch {
	case v.oldDropped:
		c.state, c.healthy = "OldDropped", 0
	case len(v.lost) > 0:
		c.state, c.healthy = "Stale", 0
	case v.health == notifHealthy:
		c.healthy++
		if c.healthy >= 2*allowed {
			c.state = "Ok"
		}
	default:
		c.healthy = 0
	}
}

// reset forgets the beat counts: a new connection or registration starts over.
func (c *notifCheck) reset() {
	c.lastBeats, c.quiet, c.silent = 0, 0, 0
	c.lastFirst, c.firstQuiet, c.state, c.healthy = 0, 0, "", 0
}
