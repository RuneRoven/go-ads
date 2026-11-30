package ads

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"
)

// subsLedger is what the subs table keeps about registrations: what the caller
// requested, what is live, what is owed a delete, the pass and its waiters.
type subsLedger struct {
	gen        uint64
	requested  map[subKey]*requestedSub
	live       map[uint32]subKey
	alias      map[uint32]subKey
	suspect    map[uint32]bool
	owed       []owedHandle
	releasing  []owedHandle // owed handles a release worker is deleting
	pass       passPlan
	nextChunk  uint64
	waiters    map[uint64]*subsWaiter
	tally      deleteTally
	tries      map[uint32]int // connections an owed delete was tried on
	beatHandle uint32         // the live heartbeat; 0 when there is none
	canary     uint32         // the live first beat, registered before the subscriptions
}

func newSubsLedger() subsLedger {
	return subsLedger{
		requested: map[subKey]*requestedSub{}, live: map[uint32]subKey{}, alias: map[uint32]subKey{},
		suspect: map[uint32]bool{}, waiters: map[uint64]*subsWaiter{}, tries: map[uint32]int{},
	}
}

// counts reports the requested set by status, for events and logs.
func (m *subsLedger) counts() (requested int, live int, pending int, failed int) {
	for _, r := range m.requested {
		switch r.status {
		case subLive:
			live++
		case subPending:
			pending++
		case subFailed, subDormant:
			failed++
		default:
		}
	}
	return len(m.requested), live, pending, failed
}

// dropBeat forgets a heartbeat that died with the subscriptions; its handle is
// released with them, so its number cannot be read as a beat once reused.
func (m *subsLedger) dropBeat() []action {
	if m.beatHandle == 0 {
		return nil
	}
	h := m.beatHandle
	m.suspect[h] = true
	m.beatHandle = 0
	return append([]action{actForgetBeat{Handle: h}}, m.dropCanary()...)
}

// dropCanary forgets the first beat, as dropBeat does the last.
func (m *subsLedger) dropCanary() []action {
	if m.canary == 0 {
		return nil
	}
	h := m.canary
	m.suspect[h] = true
	m.canary = 0
	return []action{actForgetBeat{Handle: h}}
}

// wake gives dormant entries a fresh count: something happened that can
// change the PLC's answer.
func (m *subsLedger) wake() {
	for _, r := range m.requested {
		if r.status == subDormant {
			r.status, r.failures = subFailed, 0
		}
	}
}

// markSuspect marks the live handles of keys (all when keys is nil) for release
// and re-add on the next pass.
func (m *subsLedger) markSuspect(keys []subKey) []action {
	var out []action
	for h, k := range m.live {
		if keys != nil && !slices.Contains(keys, k) {
			continue
		}
		m.suspect[h] = true
		delete(m.live, h)
		out = append(out, actUnbind{Handle: h})
		if r := m.requested[k]; r != nil {
			r.status, r.handle = subPending, 0
		}
	}
	return out
}

// planPass collects the deletes and the keys of a new pass; user keys already
// queued stay ahead.
func (m *subsLedger) planPass() {
	for _, o := range m.owed {
		m.pass.deletes = append(m.pass.deletes, o.handle)
		m.tries[o.handle] = o.tries
	}
	m.owed = nil
	for h := range m.suspect {
		m.pass.deletes = append(m.pass.deletes, h)
	}
	clear(m.suspect)
	var keys []subKey
	for k, r := range m.requested {
		if (r.status == subPending || r.status == subFailed) && !slices.Contains(m.pass.queue, k) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	m.pass.queue = append(m.pass.queue, keys...)
	if m.pass.size == 0 {
		m.pass.size = subscribeChunk
	}
}

// current reports whether a worker result belongs to the work in flight.
func (m *subsLedger) current(ev subsEvent) bool {
	if ev.Gen != m.gen || !m.pass.busy {
		return false
	}
	switch ev.Kind {
	case subsKindItem, subsKindChunkDone:
		return ev.Chunk == m.pass.chunkID && m.pass.chunk != nil
	case subsKindDeleteDone:
		return m.pass.deleting != nil
	case subsKindBeatDone:
		if ev.First {
			return m.pass.canary
		}
		return m.pass.beat
	default:
		return false
	}
}

// item records one add's outcome.
func (m *subsLedger) item(it subsItem) []action {
	m.pass.got[it.Key] = true
	r := m.requested[it.Key]
	if it.Err == nil {
		return m.bind(it.Key, r, it.Handle)
	}
	if r == nil {
		return nil
	}
	m.fill(it.Key, failResult(it.Err))
	r.err = it.Err
	if statusFor(it.Err) == subPending {
		r.status = subPending // retried; a pass that ends short says so once
		return nil
	}
	out := m.heldUntilClose(r)
	r.failures++
	r.status = subFailed
	if r.failures < resubscribeMaxAttempts {
		return out
	}
	r.status = subDormant
	return append(out, actLog{
		Level: slog.LevelError, Code: CodeSymbolNotFound, Err: it.Err,
		Msg:   "a subscription stopped being retried after its attempts were refused; it stays requested",
		Attrs: []any{"symbol", r.cfg.SymbolName, "attempts", r.failures},
	}, actEmit{Event: Event{Kind: EventSubscriptionsDormant, Count: 1, Err: newError(CodeSymbolNotFound, "", it.Err)}})
}

// heldUntilClose says once that an entry never bound stays requested: with no
// handle to name it, only Close removes it.
func (m *subsLedger) heldUntilClose(r *requestedSub) []action {
	if r.alias != 0 || r.saidHeld {
		return nil
	}
	r.saidHeld = true
	return []action{actLog{
		Level: slog.LevelError, Code: CodeNotifAddRefused, Err: r.err,
		Msg:   "a subscription was accepted but not bound; it stays requested and is retried until Close",
		Attrs: []any{"symbol", r.cfg.SymbolName},
	}}
}

// bind makes a successful add live, or releases it when the key was deleted
// meanwhile or its number would collide with another key's alias.
func (m *subsLedger) bind(key subKey, r *requestedSub, h uint32) []action {
	if r == nil {
		m.pass.deletes = append(m.pass.deletes, h)
		return nil
	}
	if other, taken := m.alias[h]; taken && other != key && r.alias == 0 {
		m.pass.deletes = append(m.pass.deletes, h)
		r.collisions++
		out := []action{actLog{
			Level: slog.LevelWarn, Code: CodeNotifAliasCollision,
			Msg:   "the PLC handed out a handle number the caller holds for another subscription; adding again",
			Attrs: []any{"symbol", r.cfg.SymbolName, "handle", h, "attempt", r.collisions},
		}}
		if r.collisions >= aliasCollisionTries {
			r.status = subPending
			m.fill(key, SumNotificationResult{Skipped: newError(CodeNotifAliasCollision, "", nil)})
			return out
		}
		m.pass.queue = append([]subKey{key}, m.pass.queue...)
		return out
	}
	r.status, r.handle, r.failures, r.collisions, r.err = subLive, h, 0, 0, nil
	if r.alias == 0 {
		r.alias = h
		m.alias[h] = key
	}
	m.live[h] = key
	m.fill(key, SumNotificationResult{Handle: r.alias})
	return []action{actBind{Handle: h, Key: key, Cfg: r.cfg}}
}

// chunkDone settles the chunk in flight: keys without a result were not
// attempted and stay pending. Then the next chunk is sized from this one.
func (m *subsLedger) chunkDone(now time.Time, ev subsEvent) {
	// Too many for this PLC in one request: send the unanswered keys again in
	// halves; the size halves each time, so this ends.
	if chunkTimedOut(ev.Err) && len(m.pass.chunk) > subscribeChunkMin {
		rest := slices.DeleteFunc(slices.Clone(m.pass.chunk), func(k subKey) bool { return m.pass.got[k] })
		m.pass.size = max(subscribeChunkMin, len(m.pass.chunk)/2)
		m.pass.queue = slices.Concat(rest, m.pass.queue)
		m.pass.chunk, m.pass.busy = nil, false
		return
	}
	for _, k := range m.pass.chunk {
		if m.pass.got[k] {
			continue
		}
		if r := m.requested[k]; r != nil {
			r.status = subPending
			r.err = notAttempted(ev.Err)
			m.fill(k, SumNotificationResult{Skipped: r.err})
		}
	}
	m.pass.size = nextSubscribeChunk(m.pass.size, now.Sub(m.pass.sentAt))
	m.pass.chunk, m.pass.busy = nil, false
}

// deleteDone counts the PLC's answers (I4) and keeps what no delete reached as
// owed for the next connection.
func (m *subsLedger) deleteDone(ev subsEvent) []action {
	var t deleteTally
	for _, h := range m.pass.deleting {
		code, answered := ev.Codes[h]
		if answered {
			t.add(code)
			delete(m.tries, h)
		}
		m.fillDelete(h, code)
	}
	m.tally.deleted += t.deleted
	m.tally.handleGone += t.handleGone
	m.tally.clientGone += t.clientGone
	m.pass.deleting, m.pass.busy = nil, false
	out := m.oweUnreached(ev.Unreached)
	out = append(out, actLog{
		Level: slog.LevelInfo, Code: CodeNotifHandlesReleased,
		Msg:   "released PLC notification handles",
		Attrs: []any{"deleted", t.deleted, "handleGone", t.handleGone, "clientGone", t.clientGone, "unreached", len(ev.Unreached)},
	})
	if t.clientGone > 0 {
		out = append(out, actEmit{Event: Event{
			Kind: EventClientDropped, Count: t.clientGone,
			Err: newError(CodeNotifClientUnknown, "", nil),
		}})
	}
	return out
}

// owedHandles lists the registrations owed to the PLC, for the conn worker to
// delete before the reload.
func (m *subsLedger) owedHandles() []uint32 {
	out := make([]uint32, 0, len(m.owed))
	for _, o := range m.owed {
		out = append(out, o.handle)
	}
	return out
}

// oweUnreached keeps deletes no request reached for the next connection; after
// owedTries connections they are left to the orphan path (R-RECON-018).
func (m *subsLedger) oweUnreached(hs []uint32) []action {
	notReached := newError(CodeNotifReleaseFailed, "", errors.New("no delete reached the PLC"))
	dropped := 0
	for _, h := range hs {
		for _, w := range m.waiters {
			if w.codes != nil && slices.Contains(w.handles, h) {
				w.err = notReached
			}
		}
		m.tries[h]++
		if m.tries[h] >= owedTries {
			delete(m.tries, h)
			dropped++
			continue
		}
		m.owed = append(m.owed, owedHandle{handle: h, tries: m.tries[h]})
	}
	if dropped == 0 {
		return nil
	}
	return []action{actLog{
		Level: slog.LevelWarn, Code: CodeNotifReleaseFailed,
		Msg:   "gave up deleting handles of an earlier connection; the orphan path deletes them if they stream",
		Attrs: []any{"handles", dropped},
	}}
}

// retryable reports whether an entry is left that a pass would add again.
func (m *subsLedger) retryable() bool {
	for _, r := range m.requested {
		if r.status == subPending || r.status == subFailed {
			return true
		}
	}
	return false
}

// lostOnce counts entries that were live once and have no handle now.
func (m *subsLedger) lostOnce() int {
	n := 0
	for _, r := range m.requested {
		if r.alias != 0 && r.status != subLive {
			n++
		}
	}
	return n
}

// fill records key's result in every add waiting for it.
func (m *subsLedger) fill(key subKey, res SumNotificationResult) {
	for _, w := range m.waiters {
		if w.results == nil || !slices.Contains(w.keys, key) {
			continue
		}
		if _, done := w.results[key]; !done {
			w.results[key] = res
		}
	}
}

func (m *subsLedger) fillDelete(h uint32, code ReturnCode) {
	for _, w := range m.waiters {
		if named, ok := w.via[h]; ok {
			h = named
		}
		if w.codes == nil || !slices.Contains(w.handles, h) {
			continue
		}
		if _, done := w.codes[h]; !done {
			w.codes[h] = code
		}
	}
}

// replies answers every waiter whose outcome is complete.
func (m *subsLedger) replies() []action {
	// A pass registering the beat answers after it: the caller's data is
	// guarded from the moment its add returns.
	if m.pass.beat {
		return nil
	}
	var out []action
	ids := make([]uint64, 0, len(m.waiters))
	for id := range m.waiters {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		w := m.waiters[id]
		if w.results != nil && len(w.results) == len(w.keys) {
			res := make([]SumNotificationResult, len(w.keys))
			for i, k := range w.keys {
				res[i] = w.results[k]
			}
			out = append(out, actReply{ReqID: id, Results: res})
			delete(m.waiters, id)
		}
		if w.codes != nil && len(w.codes) == len(w.handles) {
			codes := make([]ReturnCode, len(w.handles))
			for i, h := range w.handles {
				codes[i] = w.codes[h]
			}
			out = append(out, actReply{ReqID: id, Codes: codes, Err: w.err})
			delete(m.waiters, id)
		}
	}
	return out
}

// failAll answers every waiter with err.
func (m *subsLedger) failAll(err error) []action {
	ids := make([]uint64, 0, len(m.waiters))
	for id := range m.waiters {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]action, 0, len(ids))
	for _, id := range ids {
		out = append(out, actReply{ReqID: id, Err: err})
	}
	clear(m.waiters)
	return out
}

// accept records an add: a key already live is a duplicate and is not
// recorded; any other key is requested and will be added by the next pass.
func (m *subsLedger) accept(ev subsEvent) []action {
	w := &subsWaiter{results: map[subKey]SumNotificationResult{}}
	var mine []subKey
	for _, cfg := range ev.Configs {
		key := subKey(symbolKey(cfg.SymbolName))
		w.keys = append(w.keys, key)
		r := m.requested[key]
		switch {
		case r != nil && r.status == subLive:
			w.results[key] = SumNotificationResult{Skipped: newError(CodeNotifDuplicate, "", fmt.Errorf("symbol %q", cfg.SymbolName))}
			continue
		case r == nil:
			r = &requestedSub{status: subPending}
			m.requested[key] = r
		case r.status == subDormant:
			r.status, r.failures = subFailed, 0
		default:
		}
		r.cfg = cfg
		if !slices.Contains(mine, key) {
			mine = append(mine, key)
		}
	}
	m.waiters[ev.ReqID] = w
	rest := slices.DeleteFunc(m.pass.queue, func(k subKey) bool { return slices.Contains(mine, k) })
	m.pass.queue = slices.Concat(mine, rest)
	return m.replies()
}

// unwant removes the keys a delete names (I3), queues their handles for
// release, and answers handles that name nothing of ours with a raw delete.
func (m *subsLedger) unwant(ev subsEvent) []action {
	w := &subsWaiter{handles: slices.Clone(ev.Handles), codes: map[uint32]ReturnCode{}, via: map[uint32]uint32{}}
	m.waiters[ev.ReqID] = w
	var out []action
	for _, h := range ev.Handles {
		key, isAlias := m.alias[h]
		if !isAlias {
			if k, live := m.live[h]; live {
				// A re-bind number is not a name (rule 4): released, the key stays.
				delete(m.live, h)
				if r := m.requested[k]; r != nil {
					r.status, r.handle = subPending, 0
				}
			}
			out = append(out, actUnbind{Handle: h})
			m.pass.deletes = append(m.pass.deletes, h)
			continue
		}
		r := m.requested[key]
		delete(m.alias, h)
		delete(m.requested, key)
		m.pass.queue = slices.DeleteFunc(m.pass.queue, func(k subKey) bool { return k == key })
		if r == nil || r.handle == 0 {
			w.codes[h] = ReturnCodeNoErrors
			continue
		}
		delete(m.live, r.handle)
		out = append(out, actUnbind{Handle: r.handle})
		m.pass.deletes = append(m.pass.deletes, r.handle)
		if r.handle != h {
			w.via[r.handle] = h // the caller hears the answer for the live number
		}
	}
	if len(m.requested) == 0 {
		out = append(out, actChannelFree{})
	}
	return append(out, m.replies()...)
}

// holdsAny reports whether any registration is ours to release.
func (m *subsLedger) holdsAny() bool {
	return len(m.live) > 0 || len(m.owed) > 0 || len(m.releasing) > 0 || len(m.suspect) > 0 || len(m.pass.deletes) > 0 || m.beatHandle != 0 || m.canary != 0
}

// closeBeat ends the beat registration in flight at Close; its handle is
// released with the rest.
func (m *subsLedger) closeBeat(ev subsEvent) {
	if ev.First {
		m.pass.canary, m.pass.busy = false, false
		m.canary = ev.Handle
		return
	}
	m.pass.beat, m.pass.busy = false, false
	m.beatHandle = ev.Handle
}

// subsRelease starts the delete of everything the session holds, for Close.
func (m *subsLedger) release() []action {
	var hs []uint32
	for h := range m.live {
		hs = append(hs, h)
	}
	for _, o := range m.owed {
		hs = append(hs, o.handle)
	}
	for h := range m.suspect {
		hs = append(hs, h)
	}
	hs = append(hs, m.pass.deletes...)
	var out []action
	for _, b := range []*uint32{&m.beatHandle, &m.canary} {
		if *b != 0 {
			hs = append(hs, *b)
			out = append(out, actForgetBeat{Handle: *b})
			*b = 0
		}
	}
	slices.Sort(hs)
	hs = slices.Compact(hs)
	clear(m.live)
	clear(m.suspect)
	m.owed, m.pass.deletes = nil, nil
	if len(hs) == 0 {
		return out
	}
	m.pass.deleting, m.pass.busy = hs, true
	return append(out, actUnbindAll{}, actDeleteHandles{Gen: m.gen, Handles: hs})
}

// releaseOwed starts the delete of what earlier connections still hold.
func (m *subsMachine) releaseOwed() []action {
	if len(m.releasing) > 0 || len(m.owed) == 0 {
		return nil
	}
	hs := m.owedHandles()
	m.releasing, m.owed = m.owed, nil // a pass meanwhile must not delete them again
	return []action{actDeleteHandles{Gen: m.gen, Handles: hs, Release: true}}
}

// released settles the owed deletes the conn worker sent: answered ones
// are done, unreached ones cost a try (R-RECON-018).
func (m *subsLedger) released(ev subsEvent) []action {
	var t deleteTally
	var unreached []uint32
	for _, o := range m.releasing {
		if code, ok := ev.Codes[o.handle]; ok {
			t.add(code)
			delete(m.tries, o.handle)
			continue
		}
		if slices.Contains(ev.Unreached, o.handle) {
			m.tries[o.handle] = o.tries
			unreached = append(unreached, o.handle)
			continue
		}
		m.owed = append(m.owed, o) // no answer: owed again
	}
	m.releasing = nil
	m.tally.deleted += t.deleted
	m.tally.handleGone += t.handleGone
	m.tally.clientGone += t.clientGone
	out := m.oweUnreached(unreached)
	return append(out, actLog{
		Level: slog.LevelInfo, Code: CodeNotifHandlesReleased,
		Msg:   "released the lost connection's notification handles",
		Attrs: []any{"deleted", t.deleted, "handleGone", t.handleGone, "clientGone", t.clientGone, "unreached", len(unreached)},
	})
}

// reclaim takes the handle of an add answered too late to be used: the PLC
// holds it, so it is owed to the next connection, or deleted on this one.
func (m *subsLedger) reclaim(it subsItem, offline bool) {
	if it.Err != nil || it.Handle == 0 {
		return
	}
	if _, ours := m.live[it.Handle]; ours {
		return
	}
	if offline {
		m.owed = append(m.owed, owedHandle{handle: it.Handle})
		return
	}
	if !slices.Contains(m.pass.deletes, it.Handle) {
		m.pass.deletes = append(m.pass.deletes, it.Handle)
	}
}
