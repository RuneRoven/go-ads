package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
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
// while leaving the reserve free. On TwinCAT 2 a full router stopped the whole
// runtime in tests, so the rest is not sent. A router that cannot be read is
// not a reason to refuse.
func (sess *Session) routerBudget(ctx context.Context, reqs []SumNotificationRequest) int {
	c := sess.client.Load()
	if c == nil || len(reqs) == 0 {
		return len(reqs)
	}
	maxMem, avail, err := c.routerMemory(ctx)
	if err != nil || maxMem == 0 {
		sess.logger.Log(ctx, sess.repeats.level("routerUnreadable"),
			"cannot read the PLC router's memory; subscriptions are not checked against it", "error", err)
		return len(reqs)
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
		sess.logger.Error("not subscribing all of these: the PLC router would be left with less than its reserve",
			"sent", keep, "refused", len(reqs)-keep, "routerMem", maxMem, "free", avail, "reserve", reserve,
			"detail", "on TwinCAT 2 a full router stopped the whole runtime in tests and only a power cycle recovered it; subscribe fewer symbols, or structs and arrays instead of their members, or poll")
	}
	if left := int64(avail) - need; keep > 0 && left < int64(maxMem)/4 {
		sess.logger.Log(ctx, sess.repeats.level("routerLow"),
			"the PLC router will have less than a quarter of its memory free after this subscribe",
			"routerMem", maxMem, "freeAfter", left)
	}
	return keep
}
