package ads

import "context"

// Production helpers only tests use; they drive the shell the way the tables do.

// restoreSubscriptions starts a pass on a new connection and waits for it; out
// of RUN it refuses, so the reconnect waits for RUN without spending an attempt.
func (sess *Session) restoreSubscriptions() error {
	if sess.subsRequested.Load() > 0 {
		if err := sess.requireRunningRuntime("restoring subscriptions"); err != nil {
			return err
		}
	}
	return sess.postSettled(context.Background(), sess.startShell(), subsEvent{Kind: subsKindRestore, Gen: sess.subsGen.Add(1)})
}

// suspendSubscriptions parks the subscriptions for the next connection: what
// the PLC may still hold is deleted before the next pass adds anything.
func (sess *Session) suspendSubscriptions() {
	if sh := sess.sh.Load(); sh != nil {
		sh.postWait(shellMsg{subs: &subsEvent{Kind: subsKindSuspend}})
	}
}

// lastOnlineChange returns the most recent online change this session saw,
// and false if it has seen none.
func (sess *Session) lastOnlineChange() (onlineChangeEvent, bool) {
	sess.onlineChange.mu.Lock()
	defer sess.onlineChange.mu.Unlock()
	return sess.onlineChange.last, sess.onlineChange.haveLast
}

// rtPermits reports whether a call gated on the runtime may go to the PLC.
func rtPermits(s rtState) bool { return s != rtNotServing }

// reconnectAttemptsForTest exposes the dial counter to tests in this package.
func (l *sessionLifecycle) reconnectAttemptsForTest() int64 {
	return l.reconnectAttempts.Load()
}
