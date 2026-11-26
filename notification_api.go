package ads

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// notificationManager owns the connection-level notification state: the per-handle
// symbol map, the configs for reconnect re-subscribe, the user channel, and the
// last-subscribe timestamp that suppresses race-window warnings.
//
// Lock ordering: NEVER hold cache.lock and notifications.lock at once.
// activeNotification pairs the symbol with its channel here rather than on the
// symbol struct, keeping notifications.lock-guarded state out of cache.symbols.
type activeNotification struct {
	Sym *symbol
	Ch  chan<- *Update
	// order serializes delivery on this handle; set on first dispatch.
	order *handleOrder
	// rate counts this subscription's samples across re-subscribes.
	rate *symbolRate
}

// handleOrder makes the stamp check and the send for one handle a single step,
// so a replayed early sample and a live one cannot swap on the way out.
type handleOrder struct {
	mu sync.Mutex
	// lastStamp is the PLC timestamp of the newest sample delivered on this handle.
	lastStamp uint64
}

type notificationManager struct {
	lock                sync.Mutex
	activeNotifications map[uint32]activeNotification
	// rates outlive handles: one per subscribed symbol, keyed like configsByKey.
	rates map[string]*symbolRate
	// unreleased are handles a release never got to the PLC; the next
	// takeNotificationHandles hands them out again.
	unreleased          []uint32
	notificationChannel chan *Update

	// lastSubscribeNs is the last time anything in the subscribe lifecycle
	// happened — a subscribe started, a subscribe finished, or a sweep refreshed
	// it. Deliberately all three: it drives only the short subscribeRaceWindow
	// tail that covers the gap after the last commit, and that tail should extend
	// past whichever of those happened most recently. It says nothing about what
	// is in flight; openSubscribes answers that.
	lastSubscribeNs atomic.Int64

	// Each in-flight subscribe with the time it began or last completed an Add, so
	// each is bounded by its own progress. A shared counter plus one timestamp could
	// not express this: the pair was not atomic, and one slot recorded when the last
	// quiet period ended rather than when anything in flight began. Lock order:
	// openMu then earlyMu, never reverse.
	openMu             sync.Mutex
	openSubscribes     map[subscribeToken]int64
	nextSubscribeToken uint64

	// earlySamples holds samples that arrived for a handle before its
	// activeNotifications insert landed, keyed by handle. Guarded by
	// earlyMu (separate from lock so buffering never serializes against
	// the dispatch hot path). Only the most recent sample per handle is
	// kept — the point is not to replay history but to not lose the ONLY
	// sample a static symbol ever emits, and a live symbol's later samples
	// arrive on the normal path anyway.
	earlyMu      sync.Mutex
	earlySamples map[uint32]earlySample
	// earlyBytes is the total content held in earlySamples. The handle cap alone
	// does not bound memory: a sample is network-sized, and struct or array
	// symbols run to tens of KB, so 4096 of them is hundreds of MB decided
	// entirely by what the PLC sends for handles we do not recognise.
	earlyBytes int

	// heartbeatHandle is an internal CYCLIC notification on the symbol-version
	// index group. A subscription can die silently (TC3 across CONFIG->RUN: TCP up,
	// symbol version unchanged, no error, no more samples), and an on-change
	// subscription may be silent legitimately -- so only a cyclic beat's silence is
	// conclusive. 0xF008 dies with the runtime's notification table and its payload
	// is the symbol version, so each beat doubles as online-change detection.
	heartbeatHandle atomic.Uint32
	// heartbeatBeats counts delivered beats; the watchdog compares it against the
	// previous tick so the decision never touches a clock. A wall-clock step -- an
	// IPC with no RTC on its first NTP sync, a resumed VM -- otherwise reads as
	// elapsed time and kills every live subscription.
	heartbeatBeats atomic.Uint64

	// orphanDelete tracks unknown-handle Delete attempts so we don't spam
	// the PLC when a previously-leaked subscription keeps firing. Guarded
	// by orphanMu (separate from notifications.lock so the throttle check
	// doesn't serialize against the dispatch hot path).
	orphanMu   sync.Mutex
	orphanSeen map[uint32]time.Time
	orphanSem  chan struct{} // bounded concurrency: cap = orphanDeleteMaxConcurrency
}

// subscribeToken identifies one in-flight subscribe. Returned by beginSubscribe
// and handed back to endSubscribe so each subscribe closes its own entry rather
// than sharing a counter with every other one.
type subscribeToken uint64

// earlySample is one buffered notification sample awaiting its handle's
// activeNotifications insert.
type earlySample struct {
	timestamp uint64
	content   []byte
}

// orphanReportInterval bounds how often the orphan sample/delete lines appear.
const orphanReportInterval = 30 * time.Second

// Reasons a batch subscribe refused to commit an entry, reported via
// SumNotificationResult.Skipped. They are sentinels because the right response
// differs per reason and callers should branch with errors.Is rather than on
// message text: a stranded or transport-failed entry is worth retrying, a
// duplicate or channel mismatch is a caller bug that retrying cannot fix.
//
// Each is wrapped with the symbol name, so errors.Is matches while the message
// still says which symbol.
var (
	// ErrNotificationDuplicate — the symbol already has an active notification.
	ErrNotificationDuplicate = errors.New("symbol already subscribed")
	// ErrNotificationChannelMismatch — all notifications on one connection must
	// share a single updateReceiver channel.
	ErrNotificationChannelMismatch = errors.New("all notifications on a connection must use the same updateReceiver channel")
	// ErrNotificationSymbolVanished — the symbol left the cache between resolve
	// and commit (online change, or a concurrent LoadSymbols).
	ErrNotificationSymbolVanished = errors.New("symbol removed from cache during subscribe")
	// ErrNotificationStrandedByReload — the symbol cache was reloaded while the
	// batch was in flight, so this entry's registration no longer exists.
	// Retryable: the caller (or resubscribeNotifications) should re-subscribe.
	ErrNotificationStrandedByReload = errors.New("symbol cache reloaded during batch subscribe")
	// ErrNotificationTransportFailure — the batch could not be sent.
	ErrNotificationTransportFailure = errors.New("batch transport failure")
)

// StaleInfo says why an Update's value may predate an online change. Reason is
// one of the Reason* constants; Code is the same cause as an error code.
type StaleInfo struct {
	Reason Reason
	Code   Code
}

// Update is delivered to the user channel for each PLC notification sample.
// Stale is non-nil only on the first sample following a stale-cache detection
// (R-NOT-017 one-shot); the field is nil for normal samples. Couples the
// "this sample may be stale" signal with the reason in a single check —
// callers do `if u.Stale != nil { /* handle stale */ }`.
type Update struct {
	Variable  string
	Value     string
	TimeStamp time.Time
	Stale     *StaleInfo
}

// NotificationConfig holds configuration for a symbol notification, used for
// batch add and reconnect re-subscribe. MaxDelay and CycleTime use
// time.Duration for consistency with SumNotificationRequest and the rest of
// the standard library.
type NotificationConfig struct {
	SymbolName       string
	MaxDelay         time.Duration
	CycleTime        time.Duration
	TransmissionMode TransMode
}

// resubscribeMaxAttempts caps Skipped-config retries across reconnect cycles
// to prevent infinite churn on persistently-flapping symbols. After the cap
// the config is dropped with a Warn log; the user must re-subscribe via
// AddSymbolNotification to re-establish.
const resubscribeMaxAttempts = 3

// takeNotificationHandles empties activeNotifications and returns every handle the
// PLC still holds, heartbeat included -- the point, since the heartbeat is not in
// that map and callers open-coding this forgot it, leaving the session with no beat.
// quiesceDispatch makes in-flight samples for the doomed handles read as race-window
// noise; the heartbeat clock restarts rather than zeroing, which would park the watcher.
func (sess *Session) takeNotificationHandles(quiesceDispatch bool) []uint32 {
	sess.notifications.lock.Lock()
	handles := make([]uint32, 0, len(sess.notifications.activeNotifications)+1)
	for h := range sess.notifications.activeNotifications {
		handles = append(handles, h)
	}
	if quiesceDispatch {
		sess.notifications.lastSubscribeNs.Store(monoNanos())
	}
	sess.notifications.activeNotifications = make(map[uint32]activeNotification)
	handles = append(handles, sess.notifications.unreleased...)
	sess.notifications.unreleased = nil
	sess.notifications.lock.Unlock()

	if hb := sess.notifications.heartbeatHandle.Swap(0); hb != 0 {
		handles = append(handles, hb)
	}
	return handles
}

// releaseNotificationHandles best-effort deletes handles PLC-side and reports how
// each delete went. why names the caller in the log, since "requested=N
// deleted=M" is otherwise untraceable in a shutdown trace.
func (sess *Session) releaseNotificationHandles(ctx context.Context, handles []uint32, why string) deleteTally {
	if len(handles) == 0 {
		return deleteTally{}
	}
	tally, unreached := sess.bestEffortDeleteReporting(ctx, handles)
	if len(unreached) > 0 {
		// The PLC still serves these; forgetting them doubles its load after the link returns.
		sess.notifications.lock.Lock()
		sess.notifications.unreleased = append(sess.notifications.unreleased, unreached...)
		sess.notifications.lock.Unlock()
	}
	sess.logger.Info("released PLC notification handles", "why", why,
		"requested", len(handles), "deleted", tally.deleted,
		"alreadyGone", tally.handleGone, "clientUnknown", tally.clientGone,
		"keptForLater", len(unreached))
	return tally
}

const (
	// subscribeChunk is how many symbols one Add request carries at most; each
	// chunk is committed, and streaming, before the next is sent.
	subscribeChunk = 100
	// subscribeChunkMin is the smallest chunk a slow PLC is shrunk to.
	subscribeChunkMin = 25
	// subscribeChunkSlow is how long a chunk may take before the next is halved.
	subscribeChunkSlow = 2 * time.Second
)

// nextSubscribeChunk halves the chunk after a slow one, down to subscribeChunkMin.
func nextSubscribeChunk(size int, took time.Duration) int {
	if took <= subscribeChunkSlow {
		return size
	}
	return max(subscribeChunkMin, size/2)
}

// largestFirst returns the indexes of configs, largest symbol first, equal
// sizes in the caller's order. A TwinCAT 2 PLC that gets its first large
// notification while hundreds of small ones already stream drops every
// notification of the connection (measured: an 18 KB array after 550
// counters); registered first, the same set runs. Symbols are looked up in
// batches here, which the chunks would do anyway.
func (sess *Session) largestFirst(ctx context.Context, configs []NotificationConfig) []int {
	order := make([]int, len(configs))
	names := make([]string, len(configs))
	for i, c := range configs {
		order[i] = i
		names[i] = c.SymbolName
	}
	if state, known := sess.knownRuntimeState(); known && state != ADSStateRun {
		return order // the chunks refuse the batch; nothing to look up
	}
	sess.prefetchHandles(ctx, names)
	size := make([]uint32, len(configs))
	sess.cache.lock.Lock()
	for i, n := range names {
		if s := sess.cache.symbols[symbolKey(n)]; s != nil {
			size[i] = s.Length
		}
	}
	sess.cache.lock.Unlock()
	sort.SliceStable(order, func(a, b int) bool { return size[order[a]] > size[order[b]] })
	return order
}
