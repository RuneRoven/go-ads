package ads

import (
	"log/slog"
	"sync"
)

// repeatLog lets a warning that recurs per symbol or per connection go out at
// Warn once per session; every later one is logged at Debug.
type repeatLog struct {
	mu   sync.Mutex
	seen map[string]bool
}

// level returns Warn the first time key is seen and Debug after that.
func (r *repeatLog) level(key string) slog.Level {
	if r == nil {
		return slog.LevelWarn
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.seen[key] {
		return slog.LevelDebug
	}
	if r.seen == nil {
		r.seen = map[string]bool{}
	}
	r.seen[key] = true
	return slog.LevelWarn
}
