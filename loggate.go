package ads

import (
	"log/slog"
	"sync"
	"time"
)

// logGate keeps lines that recur from flooding the log: once lets a key out at
// its level the first time per scope, every lets it out at most per interval.
type logGate struct {
	mu   sync.Mutex
	seen map[gateKey]bool
	last map[string]time.Time
	held map[string]int
}

// gateKey scopes a once key: gen 0 is the session, any other a connection.
type gateKey struct {
	gen uint64
	key string
}

// once returns level the first time key is seen in scope gen, Debug after.
func (g *logGate) once(gen uint64, key string, level slog.Level) slog.Level {
	if g == nil {
		return level
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	k := gateKey{gen, key}
	if g.seen[k] {
		return slog.LevelDebug
	}
	if g.seen == nil {
		g.seen = map[gateKey]bool{}
	}
	g.seen[k] = true
	return level
}

// forget lets key out again in scope gen, for a condition that cleared.
func (g *logGate) forget(gen uint64, key string) {
	if g == nil {
		return
	}
	g.mu.Lock()
	delete(g.seen, gateKey{gen, key})
	g.mu.Unlock()
}

// every reports whether key may log at now, at most once per interval, and how
// many lines it held back since the last one. now must carry a monotonic reading.
func (g *logGate) every(key string, interval time.Duration, now time.Time) (ok bool, held int) {
	if g == nil {
		return true, 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if last, seen := g.last[key]; seen && now.Sub(last) < interval {
		if g.held == nil {
			g.held = map[string]int{}
		}
		g.held[key]++
		return false, 0
	}
	if g.last == nil {
		g.last = map[string]time.Time{}
	}
	g.last[key] = now
	held = g.held[key]
	delete(g.held, key)
	return true, held
}

// persistAfter is how long a transient failure repeats before it counts as
// persistent and logs at Error.
const persistAfter = time.Minute

// persistLog sets the level of a failure that repeats while it lasts: Warn the
// first time, Error once per persistAfter while it persists, Debug otherwise.
type persistLog struct {
	mu       sync.Mutex
	since    time.Time
	lastLoud time.Time
}

func (p *persistLog) level(now time.Time) slog.Level {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case p.since.IsZero():
		p.since, p.lastLoud = now, now
		return slog.LevelWarn
	case now.Sub(p.lastLoud) >= persistAfter:
		p.lastLoud = now
		return slog.LevelError
	default:
		return slog.LevelDebug
	}
}

// reset ends the streak; the next failure starts a new one at Warn.
func (p *persistLog) reset() {
	p.mu.Lock()
	p.since, p.lastLoud = time.Time{}, time.Time{}
	p.mu.Unlock()
}

// processStart anchors monoNanos; set once, never written again.
var processStart = time.Now()

// monoNanos is a monotonic nanosecond reading: it does not jump when the host
// sleeps or its clock is set. Never 0, so 0 can mean "never".
func monoNanos() int64 { return int64(time.Since(processStart)) + 1 }
