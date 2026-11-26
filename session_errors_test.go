package ads

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// The single-symbol subscribe rejects with the same sentinels and codes as the
// batch path, so a caller can branch with errors.Is on either.
func TestAddSymbolNotification_ErrorsMatchSentinels(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(sess *Session) chan *Update
		code     Code
		sentinel error
	}{
		{
			name: "channel mismatch",
			setup: func(sess *Session) chan *Update {
				preSeedSymbol(sess, "MAIN.x")
				sess.notifications.lock.Lock()
				sess.notifications.notificationChannel = make(chan *Update, 1)
				sess.notifications.lock.Unlock()
				return make(chan *Update, 1)
			},
			code: CodeNotifChannelMismatch, sentinel: ErrNotificationChannelMismatch,
		},
		{
			name: "duplicate",
			setup: func(sess *Session) chan *Update {
				ch := make(chan *Update, 1)
				seedLiveNotification(sess, "MAIN.x", 7, ch)
				sess.notifications.lock.Lock()
				sess.notifications.notificationChannel = ch
				sess.notifications.lock.Unlock()
				return ch
			},
			code: CodeNotifDuplicate, sentinel: ErrNotificationDuplicate,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sess := newNotifTestSession()
			ch := tt.setup(sess)
			_, err := sess.AddSymbolNotification(context.Background(), "MAIN.x", 0, 0, TransModeServerOnChange, ch)
			if !errors.Is(err, tt.code) || !errors.Is(err, tt.sentinel) {
				t.Errorf("err = %v, want %s matching %v", err, tt.code, tt.sentinel)
			}
		})
	}
}

func TestSession_ClosedErrorHasCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := startPipeServer(t)
		newFakeHandlePLC(t, srv, "MAIN.a")
		sess := pipeSession(t, srv)
		if _, err := sess.ReadFromSymbol(context.Background(), "MAIN.a"); !errors.Is(err, CodeSessionNotConnected) ||
			!errors.Is(err, ErrDisconnected) {
			t.Errorf("read before Connect: %v, want %s matching ErrDisconnected", err, CodeSessionNotConnected)
		}
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		sess.Close()
		_, err := sess.ReadFromSymbol(context.Background(), "MAIN.a")
		for _, target := range []error{CodeSessionClosed, ErrDisconnected, ErrTransportClosed} {
			if !errors.Is(err, target) {
				t.Errorf("read after Close: %v, want it to match %v", err, target)
			}
		}
	})
}

func TestReconnectExhausted_HasCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := startPipeServer(t)
		newFakeHandlePLC(t, srv, "MAIN.a")
		sess := pipeSession(t, srv, WithMaxReconnectAttempts(2))
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		sess.dial = func() (net.Conn, error) { return nil, errors.New("refused") }
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		err := sess.Reconnect(ctx)
		if !errors.Is(err, CodeSessionReconnectExhausted) {
			t.Errorf("Reconnect = %v, want %s", err, CodeSessionReconnectExhausted)
		}
		sess.Close()
	})
}
