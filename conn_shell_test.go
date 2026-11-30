package ads

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeSteps stands in for the network steps of the conn runner.
type fakeSteps struct {
	mu       sync.Mutex
	dials    int
	routes   int
	reloads  int
	closes   int
	dialErr  []error // the error of each dial in turn; nil past the end
	onReload func()
}

func (f *fakeSteps) dial(context.Context, uint64, bool, bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dials++
	if f.dials <= len(f.dialErr) {
		return f.dialErr[f.dials-1]
	}
	return nil
}

func (f *fakeSteps) route(context.Context, bool, bool, routeResume) error {
	f.mu.Lock()
	f.routes++
	f.mu.Unlock()
	return nil
}

func (f *fakeSteps) reload(context.Context, bool) error {
	f.mu.Lock()
	f.reloads++
	hook := f.onReload
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	return nil
}

func (f *fakeSteps) check(context.Context, checkMode, *staleSnapshot) error { return nil }

func (f *fakeSteps) closeClient(bool) {
	f.mu.Lock()
	f.closes++
	f.mu.Unlock()
}

func (f *fakeSteps) servedNone() bool { return false }

func (f *fakeSteps) count() (dials int, routes int, reloads int, closes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dials, f.routes, f.reloads, f.closes
}

type connShellRig struct {
	t     *testing.T
	sess  *Session
	sh    *shell
	steps *fakeSteps
	ids   uint64
	downs atomic.Int32
	ups   atomic.Int32
}

func shellConnOpts() connOpts {
	o := testConnOpts()
	o.backoff = BackoffConfig{InitialInterval: 10 * time.Millisecond, InitialAttempts: 100}
	o.step, o.restore, o.closeBudget = time.Hour, time.Hour, time.Hour // only the outcomes move on
	return o
}

func newConnShellRig(t *testing.T, opts connOpts) *connShellRig {
	t.Helper()
	r := &connShellRig{t: t, steps: &fakeSteps{}}
	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: "127.0.0.1", Port: 1, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
		WithAutoReconnect(false), WithTargetCheck(TargetCheckOff), WithoutAmsPeerFallback(),
		WithLocalAMS(AMSAddress{NetID: [6]byte{10, 0, 0, 1, 1, 1}, Port: 32905}),
		WithOnDisconnect(func() { r.downs.Add(1) }), WithOnReconnect(func() { r.ups.Add(1) }))
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	r.sess = sess
	r.sh = sess.startShell()
	r.sh.postWait(shellMsg{do: func(sh *shell) { sh.initConn(opts, r.steps) }})
	t.Cleanup(func() {
		sess.lifecycle.state.set(SessionStateDisconnected)
		_ = sess.Close()
	})
	return r
}

// call posts a conn request and waits for its answer.
func (r *connShellRig) call(kind int) error {
	r.t.Helper()
	r.ids++
	rep := make(chan error, 1)
	r.sh.postAsync(shellMsg{conn: &connEvent{Kind: kind, ReqID: r.ids}, connReply: rep})
	select {
	case err := <-rep:
		return err
	case <-time.After(5 * time.Second):
		r.t.Fatalf("no answer to conn request %d in %v", kind, r.state())
		return nil
	}
}

func (r *connShellRig) post(ev connEvent) { r.sh.postWait(shellMsg{conn: &ev}) }

func (r *connShellRig) state() (s connState) {
	r.sh.postWait(shellMsg{do: func(sh *shell) { s = sh.conn.state() }})
	return s
}

func (r *connShellRig) gen() (g uint64) {
	r.sh.postWait(shellMsg{do: func(sh *shell) { g = sh.conn.gen }})
	return g
}

func (r *connShellRig) waitFor(what string, cond func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out waiting for %s; conn in %v", what, r.state())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestConnShell_ConnectReachesReady(t *testing.T) {
	r := newConnShellRig(t, shellConnOpts())
	if err := r.call(connKindConnect); err != nil {
		t.Fatalf("Connect = %v, want nil", err)
	}
	if s := r.state(); s != connReady {
		t.Errorf("conn in %v after Connect, want Ready", s)
	}
	if s := r.sess.lifecycle.state.load(); s != SessionStateConnected {
		t.Errorf("session state %v, want Connected", s)
	}
	if d, ro, re, _ := r.steps.count(); d != 1 || ro != 1 || re != 1 {
		t.Errorf("dial, route, reload ran %d, %d, %d times; want once each", d, ro, re)
	}
}

func TestConnShell_FirstConnectFailureReturnsIt(t *testing.T) {
	r := newConnShellRig(t, shellConnOpts())
	refused := errors.New("refused")
	r.steps.dialErr = []error{refused}
	if err := r.call(connKindConnect); !errors.Is(err, refused) {
		t.Fatalf("Connect = %v, want the dial's error", err)
	}
	if s := r.state(); s != connDisconnected {
		t.Errorf("conn in %v, want Disconnected", s)
	}
	r.waitFor("the failed connection to close", func() bool { _, _, _, c := r.steps.count(); return c > 0 })
}

// A drop of the current connection reconnects on its own and tells the
// legacy callbacks once each way.
func TestConnShell_DropReconnects(t *testing.T) {
	r := newConnShellRig(t, shellConnOpts())
	if err := r.call(connKindConnect); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	r.post(connEvent{Kind: connKindTransportError, Gen: r.gen(), Err: ErrTransportClosed})
	r.waitFor("the second dial to reach Ready", func() bool {
		d, _, _, _ := r.steps.count()
		return d == 2 && r.state() == connReady
	})
	r.waitFor("the callbacks", func() bool { return r.downs.Load() == 1 && r.ups.Load() == 1 })
}

// A drop during Connect that its steps did not meet is reported once the
// session is published: the dead link reconnects instead of staying Ready.
func TestConnShell_DropUnmetByConnectStepsReconnects(t *testing.T) {
	r := newConnShellRig(t, shellConnOpts())
	r.sess.client.Store(&Client{tx: &transport{}, logger: r.sess.logger, ctx: context.Background(), target: r.sess.target})
	r.steps.onReload = func() {
		r.steps.onReload = nil
		r.sess.client.Load().tx.disconnected.Store(true)
		r.sh.postAsync(shellMsg{conn: &connEvent{Kind: connKindTransportError, Gen: 1, Err: ErrTransportClosed}})
	}
	if err := r.call(connKindConnect); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	r.waitFor("a second dial", func() bool { d, _, _, _ := r.steps.count(); return d == 2 })
}

// A transport error about an older connection changes nothing.
func TestConnShell_StaleDropIgnored(t *testing.T) {
	r := newConnShellRig(t, shellConnOpts())
	if err := r.call(connKindConnect); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	r.post(connEvent{Kind: connKindTransportError, Gen: r.gen() - 1, Err: ErrTransportClosed})
	if s := r.state(); s != connReady {
		t.Errorf("conn in %v after a stale drop, want Ready", s)
	}
	if d, _, _, _ := r.steps.count(); d != 1 {
		t.Errorf("%d dials, want 1", d)
	}
}

func TestConnShell_CloseEndsClosed(t *testing.T) {
	r := newConnShellRig(t, shellConnOpts())
	if err := r.call(connKindConnect); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := r.call(connKindClose); err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}
	if s := r.state(); s != connClosed {
		t.Errorf("conn in %v after Close, want Closed", s)
	}
	if s := r.sess.lifecycle.state.load(); s != SessionStateClosed {
		t.Errorf("session state %v, want Closed", s)
	}
}

// The connection generation moves once per connection the table made, and
// not on anything else that announces Connected.
func TestConnShell_GenerationAdvancesPerConnection(t *testing.T) {
	r := newConnShellRig(t, shellConnOpts())
	if err := r.call(connKindConnect); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if g := r.sess.connectedGen(); g != 1 {
		t.Fatalf("generation after Connect = %d, want 1", g)
	}
	r.post(connEvent{Kind: connKindTransportError, Gen: r.gen(), Err: ErrTransportClosed})
	r.waitFor("the reconnect", func() bool { d, _, _, _ := r.steps.count(); return d == 2 && r.state() == connReady })
	r.post(connEvent{Kind: connKindSubs, Subs: subsConverged})
	if g := r.sess.connectedGen(); g != 2 {
		t.Errorf("generation after one reconnect = %d, want 2", g)
	}
}
