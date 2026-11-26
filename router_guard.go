package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"
)

// ErrRouterMemoryLow marks a subscription the library did not send because
// the PLC's AMS router would have been left with less than its reserve.
var ErrRouterMemoryLow = errors.New("subscribing would leave the PLC router too little memory")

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

// routerReserveMin is the least memory a subscribe leaves the router; the
// reserve is a tenth of the router, but never less than this.
const routerReserveMin = 128 << 10

// routerMemory reads the router's size and free memory (AMS port 1, IG 1, IO 1).
func (c *Client) routerMemory(ctx context.Context) (maxMem, avail uint32, err error) {
	router := c.target
	router.Port = 1
	data, err := c.readOn(ctx, router, 1, 1, 32)
	if err != nil {
		return 0, 0, err
	}
	if len(data) < 8 {
		return 0, 0, fmt.Errorf("router status answer is %d bytes", len(data))
	}
	return binary.LittleEndian.Uint32(data), binary.LittleEndian.Uint32(data[4:]), nil
}

// routerMemoryAnswered reads the router, and once more if the first read got
// no answer within the request timeout: one answer lost on a bad network is not
// an overloaded PLC. unanswered is true only when neither read was answered.
func (c *Client) routerMemoryAnswered(ctx context.Context) (maxMem, avail uint32, err error, unanswered bool) {
	for range 2 {
		maxMem, avail, err = c.routerMemory(ctx)
		if !isUnservedError(err) || ctx.Err() != nil {
			return maxMem, avail, err, false
		}
	}
	return 0, 0, err, true
}

// routerCost estimates the router memory one subscription takes, as the most
// the lab PLCs used: up to twice the data, plus on TwinCAT 3 the samples held
// while MaxDelay exceeds CycleTime. Beckhoff's sizing rule counts every
// buffered sample; the PLCs held far fewer for large symbols.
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

// routerBudget reads the router and returns how many of reqs, in order, fit
// while leaving the reserve free, and why the rest may not be sent. On
// TwinCAT 2 a full router stopped the whole runtime in tests, so the rest is
// not sent. A router that answers with an error (no router status) is not a
// reason to refuse; one that does not answer at all is an overloaded PLC, and
// nothing is sent.
func (sess *Session) routerBudget(ctx context.Context, reqs []SumNotificationRequest) (int, error) {
	c := sess.client.Load()
	if c == nil || len(reqs) == 0 {
		return len(reqs), nil
	}
	maxMem, avail, err, unanswered := c.routerMemoryAnswered(ctx)
	if unanswered {
		logCode(ctx, sess.logger, slog.LevelError, CodeRouterUnresponsive, nil, "not subscribing: the PLC answered neither of two router reads; it is overloaded or unreachable",
			"subscriptions", len(reqs), "requestTimeout", c.requestTimeout,
			"detail", "an overloaded PLC stops answering requests shortly before it drops every subscription; subscribe again once it answers")
		return 0, newError(CodeRouterUnresponsive, "", nil)
	}
	if err != nil || maxMem == 0 {
		logCode(ctx, sess.logger, sess.gate.once(0, "routerUnreadable", slog.LevelWarn), CodeRouterMemoryUnreadable, err,
			"cannot read the PLC router's memory; subscriptions are not checked against it")
		return len(reqs), nil
	}
	reserve := max(int64(maxMem)/10, routerReserveMin)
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
		logCode(ctx, sess.logger, slog.LevelError, CodeRouterMemoryLow, nil, "not subscribing all of these: the PLC router would be left with less than its reserve",
			"sent", keep, "refused", len(reqs)-keep, "routerMem", maxMem, "free", avail, "reserve", reserve,
			"detail", "on TwinCAT 2 a full router stopped the whole runtime in tests and only a power cycle recovered it; subscribe fewer symbols, or structs and arrays instead of their members, or poll")
	}
	if left := int64(avail) - need; keep > 0 && left < int64(maxMem)/4 {
		logCode(ctx, sess.logger, sess.gate.once(0, "routerLow", slog.LevelWarn), CodeRouterMemoryLow, nil,
			"the PLC router will have less than a quarter of its memory free after this subscribe",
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

// watchRouter reads the router while subscriptions run. A notification load the
// PLC cannot send piles up there: in tests a router went from 2 MB to 714 KB free
// in seconds and the PLC stopped answering. Each finding is logged once per
// connection; a router that cannot be read is skipped.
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
	reserve := max(int64(maxMem)/10, routerReserveMin)
	fell := int64(slices.Max(w.free)) - int64(avail)
	detail := "a notification load the PLC cannot send piles up in its router; on TwinCAT 2 a full router stopped the whole runtime in tests. Subscribe fewer symbols, set a MaxDelay, avoid CycleTime 0, or poll"
	switch {
	case int64(avail) < reserve:
		logCode(ctx, sess.logger, level("routerWatchFull", slog.LevelError), CodeRouterMemoryLow, nil, "the PLC router is nearly full while subscriptions run",
			"routerMem", maxMem, "free", avail, "reserve", reserve, "detail", detail)
	case avail < maxMem/4:
		logCode(ctx, sess.logger, level("routerWatchLow", slog.LevelWarn), CodeRouterMemoryLow, nil, "the PLC router has less than a quarter of its memory free while subscriptions run",
			"routerMem", maxMem, "free", avail, "detail", detail)
	case fell > int64(maxMem)/4:
		logCode(ctx, sess.logger, level("routerWatchFalling", slog.LevelWarn), CodeRouterMemoryLow, nil, "the PLC router's free memory is falling fast while subscriptions run",
			"routerMem", maxMem, "free", avail, "fellWithinMinute", fell, "detail", detail)
	default:
	}
}
