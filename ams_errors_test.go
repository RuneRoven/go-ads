package ads

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"
)

// Each failure of a raw request carries its ams code and still matches what
// callers matched before: the context error, ErrTransportClosed, the router code.
func TestClientRequest_ErrorsCarryAmsCodes(t *testing.T) {
	tests := []struct {
		name    string
		arm     func(srv *scriptableServer, c *Client)
		ctx     func() (context.Context, context.CancelFunc)
		want    Code
		matches []error
	}{
		{
			name: "timeout",
			arm: func(srv *scriptableServer, _ *Client) {
				srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), time.Second)
			},
			want: CodeRequestTimeout, matches: []error{context.DeadlineExceeded},
		},
		{
			name: "cancelled",
			arm: func(srv *scriptableServer, _ *Client) {
				srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), time.Second)
			},
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				time.AfterFunc(50*time.Millisecond, cancel)
				return ctx, cancel
			},
			want: CodeRequestCancelled, matches: []error{context.Canceled},
		},
		{
			name: "closed",
			arm:  func(_ *scriptableServer, c *Client) { _ = c.Close() },
			want: CodeTCPClosed, matches: []error{ErrTransportClosed},
		},
		{
			name: "port not found",
			arm: func(srv *scriptableServer, _ *Client) {
				srv.amsErrorAfter(CommandIDRead, 1, ReturnCodeGlobalTargetPortNotFound)
			},
			want: CodeTargetPortNotFound, matches: []error{ReturnCodeGlobalTargetPortNotFound},
		},
		{
			name: "target unknown",
			arm: func(srv *scriptableServer, _ *Client) {
				srv.amsErrorAfter(CommandIDRead, 1, ReturnCodeGlobalTargetNotFound)
			},
			want: CodeTargetUnreachable, matches: []error{ReturnCodeGlobalTargetNotFound},
		},
		{
			name: "mailbox full",
			arm: func(srv *scriptableServer, _ *Client) {
				srv.amsErrorAfter(CommandIDRead, 1, ReturnCodeGlobalInsertMailboxError)
			},
			want: CodeRouterMailboxFull, matches: []error{ReturnCodeGlobalInsertMailboxError},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 300*time.Millisecond,
				WithClientLogger(slog.New(&testLogHandler{})))
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer func() { _ = c.Close() }()
			tt.arm(srv, c)
			ctx, cancel := context.WithCancel(context.Background())
			if tt.ctx != nil {
				ctx, cancel = tt.ctx()
			}
			defer cancel()

			_, err = c.GetSymbolVersion(ctx)
			if !errors.Is(err, tt.want) {
				t.Fatalf("GetSymbolVersion error = %v, want code %s", err, tt.want)
			}
			for _, m := range tt.matches {
				if !errors.Is(err, m) {
					t.Errorf("error %v no longer matches %v", err, m)
				}
			}
		})
	}
}

// A router rejection stays a router rejection under its code: it must not read
// as the device's verdict about an item.
func TestClientRequest_RouterCodeIsNotADeviceAnswer(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 300*time.Millisecond)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = c.Close() }()
	srv.amsErrorAfter(CommandIDRead, 1, ReturnCodeGlobalTargetPortNotFound)

	_, err = c.GetSymbolVersion(t.Context())
	var ams AMSError
	if !errors.As(err, &ams) {
		t.Fatalf("errors.As(AMSError) failed on %v", err)
	}
	var rc ReturnCode
	if errors.As(err, &rc) {
		t.Errorf("errors.As(ReturnCode) found %v: a router rejection reads as a device answer", rc)
	}
}

func TestMailboxFull_LogsCodeAndReturnCode(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	logs := &testLogHandler{}
	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 300*time.Millisecond,
		WithClientLogger(slog.New(logs)))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = c.Close() }()
	srv.amsErrorAfter(CommandIDRead, 1, ReturnCodeRouterMailboxFull)
	_, _ = c.GetSymbolVersion(t.Context())

	r := logs.findByMessage("mailbox is full")
	if r == nil {
		t.Fatal("no mailbox-full warning")
	}
	if r.Attrs["code"] != string(CodeRouterMailboxFull) || r.Attrs["ads_code"] != "0x0502" {
		t.Errorf("record attrs = %v, want code %s and ads_code 0x0502", r.Attrs, CodeRouterMailboxFull)
	}
}

// A full inbound queue drops frames thousands a second; the warning is not one
// line per frame.
func TestQueueOverflow_WarnsOncePerInterval(t *testing.T) {
	logs := &testLogHandler{}
	c := &Client{ctx: context.Background(), logger: slog.New(logs)}
	for range 100 {
		c.queueOverflow(CodeQueueNotifOverflow, "notification queue full")
	}
	logs.mu.Lock()
	defer logs.mu.Unlock()
	if len(logs.records) != 1 || logs.records[0].Attrs["code"] != string(CodeQueueNotifOverflow) {
		t.Errorf("100 overflows logged %d records (%v), want 1 with code %s", len(logs.records), logs.records, CodeQueueNotifOverflow)
	}
}
