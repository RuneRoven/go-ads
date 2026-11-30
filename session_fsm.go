package ads

import (
	"fmt"
	"sync/atomic"
)

// SessionState is the public state of a Session. SessionStateReloading is never
// reported; it stays for compatibility.
type SessionState uint32

const (
	SessionStateConstructed SessionState = iota
	SessionStateConnecting
	SessionStateConnected
	SessionStateReloading
	SessionStateDisconnected
	SessionStateReconnecting
	SessionStateClosed
)

func (s SessionState) String() string {
	switch s {
	case SessionStateConstructed:
		return "Constructed"
	case SessionStateConnecting:
		return "Connecting"
	case SessionStateConnected:
		return "Connected"
	case SessionStateReloading:
		return "Reloading"
	case SessionStateDisconnected:
		return "Disconnected"
	case SessionStateReconnecting:
		return "Reconnecting"
	case SessionStateClosed:
		return "Closed"
	default:
		return fmt.Sprintf("SessionState(%d)", uint32(s))
	}
}

// sessionFSM holds the public state, written by the conn table, and the epoch,
// bumped on each entry into Connected and each symbol-cache swap.
type sessionFSM struct {
	value atomic.Uint32
	epoch atomic.Uint64
}

func (s *sessionFSM) load() SessionState { return SessionState(s.value.Load()) }

// set moves the state to want. Closed is terminal, whoever set it.
func (s *sessionFSM) set(want SessionState) {
	for {
		from := s.load()
		if from == want || from == SessionStateClosed {
			return
		}
		if s.value.CompareAndSwap(uint32(from), uint32(want)) {
			if want == SessionStateConnected {
				s.epoch.Add(1)
			}
			return
		}
	}
}

// isClosed reports whether the session has reached the terminal Closed
// state.
func (sess *Session) isClosed() bool {
	return sess.lifecycle.state.load() == SessionStateClosed
}

// isDisconnected reports no live transport: a drop was detected (Disconnected) or a
// reconnect is in progress (Reconnecting).
func (sess *Session) isDisconnected() bool {
	s := sess.lifecycle.state.load()
	return s == SessionStateDisconnected || s == SessionStateReconnecting
}

// isReconnecting reports whether a reconnect attempt is in flight.
func (sess *Session) isReconnecting() bool {
	return sess.lifecycle.state.load() == SessionStateReconnecting
}

// epoch returns the session generation counter (bump rules: see sessionFSM); retry
// helpers and TOCTOU re-checks compare it to detect a change.
func (sess *Session) epoch() uint64 {
	return sess.lifecycle.state.epoch.Load()
}

// bumpEpoch advances the counter for cache.symbols swaps that skip a Connected re-entry
// (LoadSymbols, LoadSymbolList, RefreshSymbols, AutoReload).
func (sess *Session) bumpEpoch() {
	sess.lifecycle.state.epoch.Add(1)
}

// waitForReconnect blocks until an in-flight reconnect or close finishes. Retry helpers call
// it before the epoch check, or a fast transport-down error returns before epoch advances.
func (sess *Session) waitForReconnect() {
	sh := sess.sh.Load()
	if sess.isClosed() || sh == nil {
		return
	}
	var ch chan struct{}
	sh.postWait(shellMsg{do: func(sh *shell) { ch = sh.reconnectDone }})
	if ch == nil {
		return
	}
	select {
	case <-ch:
	case <-sess.lifecycle.closedCh:
	}
}
