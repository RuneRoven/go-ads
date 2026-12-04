package ads

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"slices"
	"time"
)

// Router memory one notification takes besides its data, measured on the lab
// PLCs (TwinCAT 2: 2 MB routers; TwinCAT 3: CX8190, CX7000).
const (
	routerCostCyclic      = 200
	routerCostOnChange    = 240
	routerCostCyclicTC2   = 220
	routerCostOnChangeTC2 = 1200
)

// routerBufferCap bounds what buffered samples added per notification on
// TwinCAT 3: the larger of three copies of the data and this.
const routerBufferCap = 8 << 10

// routerMemory reads the router's size and free memory (AMS port 1, IG 1, IO 1).
func (c *Client) routerMemory(ctx context.Context) (uint32, uint32, error) {
	var err error
	router := c.target
	router.Port = 1
	data, err := c.readOn(ctx, router, 1, 1, 32)
	if err != nil {
		return 0, 0, err
	}
	if len(data) < 8 {
		return 0, 0, newError(CodeFrameMalformed, "", fmt.Errorf("router status answer is %d bytes", len(data)))
	}
	return binary.LittleEndian.Uint32(data), binary.LittleEndian.Uint32(data[4:]), nil
}

// RouterStatus is one reading of the PLC's AMS router memory, in bytes.
type RouterStatus struct {
	Size uint32
	Free uint32
	At   time.Time
}

// level is how Health names a reading: Critical below the subscribe reserve,
// Low below a quarter free, Unknown before the first one.
func (r RouterStatus) level() string {
	switch {
	case r.Size == 0:
		return "Unknown"
	case int64(r.Free) < routerReserve(r.Size):
		return "Critical"
	case r.Free < r.Size/routerLowDiv:
		return "Low"
	default:
		return "Ok"
	}
}

// RouterStatus reads the PLC router's size and free memory now. Subscriptions
// cost router memory; on TwinCAT 2 a full router stopped the whole runtime.
func (sess *Session) RouterStatus(ctx context.Context) (RouterStatus, error) {
	if err := sess.requireClient(); err != nil {
		return RouterStatus{}, err
	}
	size, free, err := sess.client.Load().routerMemory(ctx)
	if err != nil || size == 0 {
		return RouterStatus{}, newError(CodeRouterMemoryUnreadable, "RouterStatus", err)
	}
	st := RouterStatus{Size: size, Free: free, At: time.Now()}
	sess.noteRouter(st)
	return st, nil
}

// noteRouter keeps a reading for Health; the shell owns it.
func (sess *Session) noteRouter(st RouterStatus) {
	if sh := sess.sh.Load(); sh != nil {
		sh.postAsync(shellMsg{do: func(sh *shell) { sh.router = st }})
	}
}

// routerMemoryAnswered reads the router, retrying once on no answer (one lost answer is not an
// overloaded PLC). unanswered is true only when neither read was answered.
func (c *Client) routerMemoryAnswered(ctx context.Context) (uint32, uint32, bool, error) {
	var maxMem uint32
	var avail uint32
	var err error
	for range 2 {
		maxMem, avail, err = c.routerMemory(ctx)
		if !isUnservedError(err) || ctx.Err() != nil {
			return maxMem, avail, false, err
		}
	}
	return 0, 0, true, err
}

// routerCost estimates router memory per subscription: up to twice the data, plus on TC3 the
// samples held while MaxDelay exceeds CycleTime. Beckhoff's rule counts every buffered sample.
func (sess *Session) routerCost(r SumNotificationRequest) int64 {
	onChange := r.TransmissionMode == TransModeServerOnChange || r.TransmissionMode == TransModeServerOnChange2
	tc2 := sess.target.Port >= 800 && sess.target.Port < 850
	var base int64
	switch {
	case tc2 && onChange:
		base = routerCostOnChangeTC2
	case tc2:
		base = routerCostCyclicTC2
	case onChange:
		base = routerCostOnChange
	default:
		base = routerCostCyclic
	}
	size := int64(r.Length)
	cost := base + 2*size
	if tc2 || !isStandardMode(r.TransmissionMode) || r.MaxDelay <= r.CycleTime {
		return cost
	}
	// A CycleTime of 0 checks every task cycle; count a 1 ms task.
	cycle := max(r.CycleTime, time.Millisecond)
	samples := int64(r.MaxDelay / cycle)
	return cost + min(2*samples*(8+size), max(3*size, routerBufferCap))
}

// routerBudget returns how many reqs fit leaving the reserve free; the rest are not sent (a full
// TC2 router stops the runtime). A router error is no reason to refuse; no answer sends nothing.
func (sess *Session) routerBudget(ctx context.Context, reqs []SumNotificationRequest) (int, error) {
	c := sess.client.Load()
	if c == nil || len(reqs) == 0 {
		return len(reqs), nil
	}
	maxMem, avail, unanswered, err := c.routerMemoryAnswered(ctx)
	if unanswered {
		logCode(ctx, sess.logger, slog.LevelError, CodeRouterUnresponsive, nil,
			"subscriptions", len(reqs), "requestTimeout", c.requestTimeout)
		return 0, newError(CodeRouterUnresponsive, "", nil)
	}
	if err != nil || maxMem == 0 {
		logCode(ctx, sess.logger, sess.gate.once(0, "routerUnreadable", slog.LevelWarn), CodeRouterMemoryUnreadable, err)
		return len(reqs), nil
	}
	sess.noteRouter(RouterStatus{Size: maxMem, Free: avail, At: time.Now()})
	reserve := routerReserve(maxMem)
	budget := int64(avail) - reserve
	var need int64
	keep := 0
	for _, r := range reqs {
		cost := sess.routerCost(r)
		if need+cost > budget {
			break
		}
		need += cost
		keep++
	}
	if keep < len(reqs) {
		logCode(ctx, sess.logger, slog.LevelError, CodeRouterMemoryLow, nil,
			"sent", keep, "refused", len(reqs)-keep, "routerMem", maxMem, "free", avail, "reserve", reserve)
	}
	if left := int64(avail) - need; keep > 0 && left < int64(maxMem)/4 {
		logCode(ctx, sess.logger, sess.gate.once(0, "routerLow", slog.LevelWarn), CodeRouterMemoryQuarter, nil,
			"routerMem", maxMem, "freeAfter", left)
	}
	if keep < len(reqs) {
		return keep, newError(CodeRouterMemoryLow, "", nil)
	}
	return keep, nil
}

// routerWatchEvery is how often the heartbeat watcher reads the router while
// subscriptions run: one small request.
const routerWatchEvery = 10 * time.Second

// routerWatch keeps the router readings of the last minute.
type routerWatch struct {
	free []uint32
}

// watchRouter reads the router while subscriptions run: a notification load the PLC cannot send
// piles up there. Each finding is logged once per connection; an unreadable router is skipped.
func (sess *Session) watchRouter(ctx context.Context, w *routerWatch) {
	c := sess.client.Load()
	if c == nil {
		return
	}
	rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	maxMem, avail, err := c.routerMemory(rctx)
	cancel()
	if err != nil || maxMem == 0 {
		return
	}
	sess.noteRouter(RouterStatus{Size: maxMem, Free: avail, At: time.Now()})
	w.free = append(w.free, avail)
	if keep := int(time.Minute / routerWatchEvery); len(w.free) > keep {
		w.free = w.free[len(w.free)-keep:]
	}
	level := func(kind string, first slog.Level) slog.Level {
		if sess.warnOncePerConnection(kind) {
			return first
		}
		return slog.LevelDebug
	}
	reserve := routerReserve(maxMem)
	fell := int64(slices.Max(w.free)) - int64(avail)
	switch {
	case int64(avail) < reserve:
		logCode(ctx, sess.logger, level("routerWatchFull", slog.LevelError), CodeRouterMemoryNearlyFull, nil,
			"routerMem", maxMem, "free", avail, "reserve", reserve)
	case avail < maxMem/routerLowDiv:
		logCode(ctx, sess.logger, level("routerWatchLow", slog.LevelWarn), CodeRouterMemoryQuarter, nil,
			"routerMem", maxMem, "free", avail)
	case fell > int64(maxMem)/4:
		logCode(ctx, sess.logger, level("routerWatchFalling", slog.LevelWarn), CodeRouterMemoryFalling, nil,
			"routerMem", maxMem, "free", avail, "fellWithinMinute", fell)
	default:
	}
}
