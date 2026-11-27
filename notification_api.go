package ads

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// activeNotification pairs the symbol with its channel, keeping notifications.lock-guarded
// state out of cache.symbols.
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

// notificationManager owns the connection-level notification state: handle map, reconnect configs,
// user channel. Lock order: NEVER hold cache.lock and notifications.lock at once.
type notificationManager struct {
	lock                sync.Mutex
	activeNotifications map[uint32]activeNotification
	// rates outlive handles: one per subscribed symbol, keyed like configsByKey.
	rates map[string]*symbolRate
	// unreleased are handles a release never got to the PLC; the next
	// takeNotificationHandles hands them out again.
	unreleased          []uint32
	notificationChannel chan *Update

	// lastSubscribeNs is the last subscribe start, finish or sweep refresh; it drives only the short
	// subscribeRaceWindow tail after the last commit. openSubscribes says what is in flight.
	lastSubscribeNs atomic.Int64

	// In-flight subscribes, each with the time it began or last finished an Add, so each is bounded
	// by its own progress. Lock order: openMu then earlyMu, never reverse.
	openMu             sync.Mutex
	openSubscribes     map[subscribeToken]int64
	nextSubscribeToken uint64

	// earlySamples: newest sample per handle that arrived before its activeNotifications insert, so a
	// static symbol's only sample is not lost. earlyMu is apart from lock to keep dispatch fast.
	earlyMu      sync.Mutex
	earlySamples map[uint32]earlySample
	// earlyBytes is the content held in earlySamples; the handle cap alone does not bound memory,
	// as samples are network-sized (struct/array symbols run to tens of KB).
	earlyBytes int

	// heartbeatHandle: internal CYCLIC notification on the symbol-version group (0xF008); only a
	// cyclic beat's silence proves a dead subscription (TC3 CONFIG->RUN). Also detects online change.
	heartbeatHandle atomic.Uint32
	// heartbeatBeats counts beats; the watchdog compares it to the last tick, never a clock, as a
	// wall-clock step (no-RTC first NTP sync, resumed VM) would kill every live subscription.
	heartbeatBeats atomic.Uint64

	// orphanDelete throttles unknown-handle Deletes so a leaked, still-firing subscription does not
	// spam the PLC. orphanMu is apart from notifications.lock to keep dispatch fast.
	orphanMu   sync.Mutex
	orphanSeen map[uint32]time.Time
	orphanSem  chan struct{} // bounded concurrency: cap = orphanDeleteMaxConcurrency
}

// subscribeToken identifies one in-flight subscribe: beginSubscribe returns it, endSubscribe
// closes that entry.
type subscribeToken uint64

// earlySample is one buffered notification sample awaiting its handle's
// activeNotifications insert.
type earlySample struct {
	timestamp uint64
	content   []byte
}

// orphanReportInterval bounds how often the orphan sample/delete lines appear.
const orphanReportInterval = 30 * time.Second

// Reasons a batch subscribe skipped an entry (SumNotificationResult.Skipped), wrapped with the
// symbol name; branch with errors.Is. Stranded/transport are retryable, duplicate/mismatch are not.
var (
	// ErrNotificationDuplicate — the symbol already has an active notification.
	ErrNotificationDuplicate = errors.New("symbol already subscribed")
	// ErrNotificationChannelMismatch — all notifications on one connection must
	// share a single updateReceiver channel.
	ErrNotificationChannelMismatch = errors.New("all notifications on a connection must use the same updateReceiver channel")
	// ErrNotificationSymbolVanished — the symbol left the cache between resolve
	// and commit (online change, or a concurrent LoadSymbols).
	ErrNotificationSymbolVanished = errors.New("symbol removed from cache during subscribe")
	// ErrNotificationStrandedByReload — the cache was reloaded mid-batch, so this registration is
	// gone. Retryable: re-subscribe.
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

// Update is delivered to the user channel for each PLC notification sample. Stale is non-nil only
// on the first sample after a stale-cache detection (R-NOT-017 one-shot).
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

// resubscribeMaxAttempts caps Skipped-config retries across reconnects; after it the config is
// dropped with a Warn and the user must re-subscribe.
const resubscribeMaxAttempts = 3

// takeNotificationHandles empties activeNotifications and returns every PLC-held handle, heartbeat
// included. quiesceDispatch refreshes lastSubscribeNs so doomed samples read as race noise.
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

// releaseNotificationHandles best-effort deletes handles PLC-side and reports each outcome; why
// names the caller in the log.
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

// largestFirst returns config indexes, largest symbol first (stable). A TwinCAT 2 PLC that gets a
// large notification after hundreds of small ones drops every notification; large-first runs.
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
	sort.SliceStable(order, func(a int, b int) bool { return size[order[a]] > size[order[b]] })
	return order
}
