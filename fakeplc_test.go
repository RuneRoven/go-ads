package ads

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// pipeSession is a Session wired to srv through net.Pipe: the public Connect
// path, no socket, no route registration, no peer listener.
func pipeSession(t *testing.T, srv *scriptableServer, opts ...SessionOption) *Session {
	t.Helper()
	base := []SessionOption{
		WithRequestTimeout(time.Second),
		WithTargetCheck(TargetCheckOff),
		WithAutoReconnect(false),
		WithoutAmsPeerFallback(),
		WithLocalAMS(AMSAddress{NetID: [6]byte{10, 0, 0, 1, 1, 1}, Port: 32905}), // a pipe has no IP to derive one from
	}
	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
		append(base, opts...)...)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	sess.dial = srv.pipe
	return sess
}

func TestFakePLC_PipeSmoke(t *testing.T) {
	srv := startPipeServer(t)
	sess := pipeSession(t, srv)
	defer sess.Close()
	if err := sess.Connect(context.Background()); err != nil {
		t.Fatalf("Connect over the pipe: %v", err)
	}
	state, err := sess.RuntimeState(context.Background())
	if err != nil || state != ADSStateRun {
		t.Errorf("RuntimeState = %v, %v; want RUN", state, err)
	}
}

// The pipe must count as durably blocked inside a synctest bubble, or fake time
// never advances and every later timing test would hang instead of running.
func TestFakePLC_SynctestSmoke(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := startPipeServer(t)
		sess := pipeSession(t, srv)
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect over the pipe: %v", err)
		}
		start := time.Now()
		time.Sleep(10 * time.Minute) // fake time: returns once every goroutine waits
		if got := time.Since(start); got != 10*time.Minute {
			t.Errorf("fake clock advanced %v, want exactly 10m", got)
		}
		if state, err := sess.RuntimeState(context.Background()); err != nil || state != ADSStateRun {
			t.Errorf("RuntimeState after 10 min of fake time = %v, %v; want RUN", state, err)
		}
		sess.Close()
		srv.stop()
	})
}
