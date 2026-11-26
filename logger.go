package ads

import (
	"encoding/hex"
	"log/slog"
	"sync/atomic"
)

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
