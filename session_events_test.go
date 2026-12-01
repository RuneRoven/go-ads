package ads

import (
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// allEventKinds walks the kinds from the first to the first unnamed one.
func allEventKinds() []EventKind {
	var out []EventKind
	for k := EventReconnecting; eventKindNames[k] != ""; k++ {
		out = append(out, k)
	}
	return out
}

func TestEventKinds_FailureKindsHaveCodes(t *testing.T) {
	failures := []EventKind{
		EventReconnecting, EventReconnectGaveUp, EventSubscriptionsLost, EventClientDropped,
		EventCollapse, EventRepeatCollapse, EventRuntimeLeftRun, EventSymbolsReloaded, EventSubscriptionsDormant,
	}
	for _, k := range failures {
		code, ok := eventCodes[k]
		if !ok {
			t.Errorf("failure event %s has no code", k)
			continue
		}
		if _, ok := catalog[code]; !ok {
			t.Errorf("event %s carries %s, which is not in the catalog", k, code)
		}
	}
	if len(eventCodes) != len(failures) {
		t.Errorf("%d kinds have codes, want the %d failure kinds only", len(eventCodes), len(failures))
	}
	if got := len(allEventKinds()); got != len(eventKindNames) {
		t.Errorf("kinds are not numbered without gaps: %d reachable, %d named", got, len(eventKindNames))
	}
}

var snakeCase = regexp.MustCompile(`^[a-z]+(_[a-z]+)*$`)

func TestEventKind_StringIsSnakeCase(t *testing.T) {
	seen := map[string]EventKind{}
	for _, k := range allEventKinds() {
		name := k.String()
		if !snakeCase.MatchString(name) {
			t.Errorf("kind %d is named %q, want snake_case", int(k), name)
		}
		if other, dup := seen[name]; dup {
			t.Errorf("kinds %d and %d share the name %q", int(other), int(k), name)
		}
		seen[name] = k
	}
	if got := EventKind(0).String(); got != "unknown" {
		t.Errorf("the zero kind is named %q, want unknown", got)
	}
}

// Every Reason the package declares maps to a cataloged code, and a stale
// sample carries that code next to its Reason.
func TestStaleInfo_CodeMatchesReason(t *testing.T) {
	reasons := declaredReasons(t)
	if len(reasons) == 0 {
		t.Fatal("no Reason constants found in defs.go")
	}
	for _, r := range reasons {
		code, ok := reasonCodes[r]
		if !ok {
			t.Errorf("Reason %q has no code", r)
			continue
		}
		if _, ok := catalog[code]; !ok {
			t.Errorf("Reason %q maps to %s, which is not in the catalog", r, code)
		}
		if info := staleInfo(r); info.Reason != r || info.Code != code {
			t.Errorf("staleInfo(%q) = %+v, want Reason %q and Code %s", r, info, r, code)
		}
	}
}

// declaredReasons parses defs.go for the Reason constants.
func declaredReasons(t *testing.T) []Reason {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "defs.go", nil, 0)
	if err != nil {
		t.Fatalf("parse defs.go: %v", err)
	}
	var out []Reason
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			continue
		}
		for _, s := range g.Specs {
			vs, ok := s.(*ast.ValueSpec)
			if !ok {
				continue
			}
			if id, ok := vs.Type.(*ast.Ident); !ok || id.Name != "Reason" {
				continue
			}
			for _, v := range vs.Values {
				if lit, ok := v.(*ast.BasicLit); ok {
					val, _ := strconv.Unquote(lit.Value)
					out = append(out, Reason(val))
				}
			}
		}
	}
	return out
}

// eventLog collects the events a callback receives.
type eventLog struct {
	mu     sync.Mutex
	events []Event
}

func (l *eventLog) add(ev Event) {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

func (l *eventLog) kinds() []EventKind {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]EventKind, len(l.events))
	for i, ev := range l.events {
		out[i] = ev.Kind
	}
	return out
}

// Validates: R-SES-028. Leaving and returning to RUN reach WithOnEvent, in order,
// with the state the runtime moved to.
func TestEvent_RuntimeLeftAndReturned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		sess := newTestConnection()
		defer sess.lifecycle.shutdown()
		WithOnEvent(got.add)(sess)

		for _, st := range []ADSState{ADSStateRun, ADSStateConfig, ADSStateRun} {
			sess.recordRuntimeState(st)
		}
		synctest.Wait()
		want := []EventKind{EventRuntimeLeftRun, EventRuntimeReturnedToRun}
		if k := got.kinds(); !slices.Equal(k, want) {
			t.Fatalf("events = %v, want %v", k, want)
		}
		left := got.events[0]
		if left.State != ADSStateConfig || left.Err == nil || left.Err.Code != CodeRuntimeNotRunning {
			t.Errorf("left-run event = %+v, want state CONFIG and %s", left, CodeRuntimeNotRunning)
		}
		if sess.cbs.Load() != nil {
			sess.cbs.Load().stop()
		}
	})
}

func TestCallbacks_EventsInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		cb := newCallbacks(got.add, slog.New(slog.DiscardHandler))
		go cb.run(t.Context())
		want := make([]EventKind, 0, 10)
		for i := range 10 {
			k := EventKind(1 + i%int(EventSubscriptionsDormant))
			want = append(want, k)
			cb.enqueue(Event{Kind: k})
		}
		synctest.Wait()
		if k := got.kinds(); !slices.Equal(k, want) {
			t.Errorf("delivered %v, want %v", k, want)
		}
		cb.stop()
	})
}

// While a callback is slow the queue coalesces by kind: counts add up, and a
// give-up is never folded away.
func TestCallbacks_CoalesceWhenFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		release := make(chan struct{})
		cb := newCallbacks(func(ev Event) {
			if ev.Kind == EventReconnecting {
				<-release
			}
			got.add(ev)
		}, slog.New(slog.DiscardHandler))
		go cb.run(t.Context())
		cb.enqueue(Event{Kind: EventReconnecting})
		synctest.Wait() // the callback now blocks
		for range callbackQueue {
			cb.enqueue(Event{Kind: EventSubscriptionsLost, Lost: 1})
		}
		cb.enqueue(Event{Kind: EventSubscriptionsLost, Lost: 1})
		cb.enqueue(Event{Kind: EventReconnectGaveUp})
		cb.enqueue(Event{Kind: EventReconnectGaveUp})
		close(release)
		synctest.Wait()

		lost, gaveUp := 0, 0
		for _, ev := range got.events {
			switch ev.Kind {
			case EventSubscriptionsLost:
				lost += ev.Lost
			case EventReconnectGaveUp:
				gaveUp++
			default:
			}
		}
		if lost != callbackQueue+1 || gaveUp != 2 {
			t.Errorf("lost total %d, gave-up events %d; want %d and 2", lost, gaveUp, callbackQueue+1)
		}
		cb.stop()
	})
}

func TestCallbacks_SlowCallbackWarns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &testLogHandler{}
		cb := newCallbacks(func(Event) { time.Sleep(callbackSlow + time.Second) }, slog.New(logs))
		go cb.run(t.Context())
		cb.enqueue(Event{Kind: EventReconnected})
		time.Sleep(callbackSlow + 2*time.Second)
		synctest.Wait()
		r := logs.findByMessage(codeText(CodeCallbackSlow))
		if r == nil || r.Attrs["code"] != string(CodeCallbackSlow) {
			t.Errorf("slow callback record = %+v, want a Warn with %s", r, CodeCallbackSlow)
		}
		cb.stop()
	})
}

// The shell never waits for a callback: a blocked one does not hold up the
// runtime table.
func TestCallbacks_BlockingCallbackDoesNotStallTheShell(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		sess := newTestConnection()
		defer sess.lifecycle.shutdown()
		WithOnEvent(func(Event) { <-block })(sess)
		for range 5 {
			sess.recordRuntimeState(ADSStateRun)
			sess.recordRuntimeState(ADSStateConfig)
		}
		if st, _ := sess.knownRuntimeState(); st != ADSStateConfig {
			t.Errorf("state = %v, want CONFIG: the shell stalled behind the callback", st)
		}
		close(block)
		sess.cbs.Load().stop()
		synctest.Wait()
	})
}

// Validates: R-SES-026. onDisconnect and onReconnect run on the callbacks
// goroutine in the order they happened, however long each takes.
func TestCallbacks_DisconnectBeforeReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var order []string
		note := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }
		sess := &Session{logger: slog.New(slog.DiscardHandler), lifecycle: &sessionLifecycle{ctx: t.Context()}}
		sess.onDisconnect = func() { time.Sleep(10 * time.Millisecond); note("down") }
		sess.onReconnect = func() { note("up") }
		for range 3 {
			sess.tellDisconnect()
			sess.tellReconnect()
		}
		time.Sleep(time.Second)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if want := []string{"down", "up", "down", "up", "down", "up"}; !slices.Equal(order, want) {
			t.Errorf("callbacks ran %v, want %v", order, want)
		}
		sess.cbs.Load().stop()
	})
}

// A version callback queued behind a slow one folds into the one already
// waiting for the same reason.
func TestCallbacks_VersionCallbacksCoalescePerReason(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var mu sync.Mutex
		calls := map[Reason]int{}
		sess := &Session{logger: slog.New(slog.DiscardHandler), lifecycle: &sessionLifecycle{ctx: t.Context()}}
		sess.versionCallback = func(r Reason) {
			if r == ReasonReloadCapExhausted {
				<-release
			}
			mu.Lock()
			calls[r]++
			mu.Unlock()
		}
		sess.tellVersion(ReasonReloadCapExhausted)
		synctest.Wait()
		for range 3 * callbackQueue {
			sess.tellVersion(ReasonOnlineChange)
		}
		close(release)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		if n := calls[ReasonOnlineChange]; n == 0 || n > callbackQueue {
			t.Errorf("%d online-change callbacks for %d reports with the queue full, want 1..%d", n, 3*callbackQueue, callbackQueue)
		}
		sess.cbs.Load().stop()
	})
}

// What was queued before stop is still delivered; nothing after it is.
func TestCallbacks_QueuedBeforeStopIsDelivered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		release := make(chan struct{})
		cb := newCallbacks(func(ev Event) {
			if ev.Kind == EventReconnecting {
				<-release
			}
			got.add(ev)
		}, slog.New(slog.DiscardHandler))
		go cb.run(t.Context())
		cb.enqueue(Event{Kind: EventReconnecting})
		synctest.Wait()
		cb.enqueue(Event{Kind: EventReconnected})
		cb.stop()
		cb.enqueue(Event{Kind: EventReconnectGaveUp})
		close(release)
		synctest.Wait()
		if k := got.kinds(); !slices.Equal(k, []EventKind{EventReconnecting, EventReconnected}) {
			t.Errorf("delivered %v, want Reconnecting then Reconnected", k)
		}
	})
}
