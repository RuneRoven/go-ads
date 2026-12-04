package ads

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

// Tests of the subscription ledger on its own, for the rules the table must
// keep whatever drives it.

func ledgerWith(keys ...subKey) *subsLedger {
	l := newSubsLedger()
	for _, k := range keys {
		l.requested[k] = &requestedSub{cfg: NotificationConfig{SymbolName: string(k)}, status: subPending}
	}
	l.pass.got = map[subKey]bool{}
	return &l
}

// A failure that is not the PLC's verdict on the symbol (a timeout, a dropped
// link) stays pending however often it repeats: an outage used to use up the
// three attempts and drop every subscription.
func TestLedger_TransientFailureNeverCountsTowardTheCap(t *testing.T) {
	l := ledgerWith("main.a")
	transient := []error{
		notAttempted(context.DeadlineExceeded),
		notAttempted(fmt.Errorf("link gone: %w", ErrTransportClosed)),
		ReturnCodeDeviceNoMoreHandles,
		ReturnCodeDeviceBusy,
	}
	for range 3 {
		for _, err := range transient {
			l.item(subsItem{Key: "main.a", Err: err})
		}
	}
	r := l.requested["main.a"]
	if r.status != subPending || r.failures != 0 {
		t.Errorf("after 12 transient failures: status %v, failures %d; want pending, 0", r.status, r.failures)
	}
}

// A refusal about the symbol itself is counted, and after three the entry
// stops being retried but stays requested.
func TestLedger_SymbolRefusalGoesDormantAfterThree(t *testing.T) {
	l := ledgerWith("main.gone")
	for i := range resubscribeMaxAttempts {
		l.item(subsItem{Key: "main.gone", Err: ReturnCodeDeviceSymbolNoFound})
		if want := i + 1; l.requested["main.gone"].failures != want && i < resubscribeMaxAttempts-1 {
			t.Fatalf("after refusal %d: failures %d, want %d", i+1, l.requested["main.gone"].failures, want)
		}
	}
	if got := l.requested["main.gone"].status; got != subDormant {
		t.Errorf("after %d refusals: status %v, want dormant", resubscribeMaxAttempts, got)
	}
}

// A chunk that timed out after the PLC answered part of it sends only the
// unanswered keys again, in a smaller chunk; the answered ones stay bound.
func TestLedger_PartlyAnsweredTimeoutSendsTheRestAgain(t *testing.T) {
	keys := make([]subKey, subscribeChunk)
	for i := range keys {
		keys[i] = subKey(fmt.Sprintf("main.n%d", i))
	}
	l := ledgerWith(keys...)
	l.pass.chunk, l.pass.busy = slices.Clone(keys), true
	for _, k := range keys[:84] {
		l.pass.got[k] = true
	}
	l.chunkDone(time.Now(), subsEvent{Err: context.DeadlineExceeded})
	if !slices.Equal(l.pass.queue, keys[84:]) {
		t.Errorf("queued again %d keys starting %v, want the %d unanswered", len(l.pass.queue), l.pass.queue[:1], len(keys)-84)
	}
	if want := max(subscribeChunkMin, len(keys)/2); l.pass.size != want {
		t.Errorf("next chunk size %d, want %d", l.pass.size, want)
	}
	if l.pass.busy || l.pass.chunk != nil {
		t.Error("the chunk is still marked in flight")
	}
}
