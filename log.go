package ads

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// logCode writes one record whose message is the code's catalog text, with the
// code, its category, the PLC's return code and err. Its source is the caller.
func logCode(ctx context.Context, lg *slog.Logger, level slog.Level, code Code, err error, args ...any) {
	if !lg.Enabled(ctx, level) {
		return
	}
	var pcs [1]uintptr
	runtime.Callers(2, pcs[:])
	r := slog.NewRecord(time.Now(), level, codeText(code), pcs[0])
	r.AddAttrs(slog.String("code", string(code)), slog.String("category", string(categoryOf(code, err))))
	if rc, ok := returnCodeOf(err); ok {
		r.AddAttrs(slog.String("ads_code", fmt.Sprintf("0x%04X", uint32(rc))))
	}
	if detail := errDetail(code, err); detail != nil {
		r.AddAttrs(slog.Any("error", detail))
	}
	if h := catalog[code].hint; h != "" {
		r.AddAttrs(slog.String("hint", h))
	}
	r.Add(args...)
	_ = lg.Handler().Handle(ctx, r)
}

// errDetail is err without the part the record already says: an *Error with
// the logged code and no Op adds only its cause.
func errDetail(code Code, err error) error {
	e, ok := err.(*Error) //nolint:errorlint // only the outermost error repeats the record's text
	if ok && e.Code == code && e.Op == "" {
		return e.Err
	}
	return err
}

// codeText is the catalog text of code, or the code itself if it has none.
func codeText(code Code) string {
	if d := catalog[code].doc; d != "" {
		return d
	}
	return string(code)
}

// returnCodeOf finds the PLC's or the router's return code inside err.
func returnCodeOf(err error) (ReturnCode, bool) {
	var rc ReturnCode
	if errors.As(err, &rc) {
		return rc, true
	}
	var ams AMSError
	if errors.As(err, &ams) {
		return ams.Code, true
	}
	return 0, false
}

// LevelTrace is a custom slog level for trace-level logging,
// below slog.LevelDebug (-4). Matches zerolog's Trace level semantics.
const LevelTrace = slog.Level(-8)

// hexAttr returns a slog.Attr that formats a byte slice as a hex string.
// Equivalent to zerolog's .Hex("key", data) method.
func hexAttr(key string, data []byte) slog.Attr {
	return slog.String(key, hex.EncodeToString(data))
}

// defaultLoggerPtr is the logger of every Session, Client and standalone
// function given none. It discards: a library logs only when asked to.
var defaultLoggerPtr atomic.Pointer[slog.Logger]

func init() {
	defaultLoggerPtr.Store(slog.New(slog.DiscardHandler))
}

func getDefaultLogger() *slog.Logger {
	return defaultLoggerPtr.Load()
}

// SetDefaultLogger sets the logger used by every Session, Client and standalone
// function (such as AddRemoteRoute) created without one. By default nothing is
// logged. A Session or Client keeps the logger it was created with.
func SetDefaultLogger(logger *slog.Logger) {
	if logger != nil {
		defaultLoggerPtr.Store(logger)
	}
}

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
func (g *logGate) every(key string, interval time.Duration, now time.Time) (bool, int) {
	var held int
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
	since    time.Time
	lastLoud time.Time
}

func (p *persistLog) level(now time.Time) slog.Level {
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
	p.since, p.lastLoud = time.Time{}, time.Time{}
}

// processStart anchors monoNanos; set once, never written again.
var processStart = time.Now()

// monoNanos is a monotonic nanosecond reading: it does not jump when the host
// sleeps or its clock is set. Never 0, so 0 can mean "never".
func monoNanos() int64 { return int64(time.Since(processStart)) + 1 }
