//go:build integration

package ads

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Long soak over counters and structs the PLC updates every task cycle, so every
// sample can be checked: values only rise, steps match the cycle, no tag stalls.
// Skipped unless ADS_LONGSOAK_MINUTES is set. Environment:
//
//	ADS_LONGSOAK_MINUTES     run length per test (required)
//	ADS_LONGSOAK_N           counters to use (default 1000)
//	ADS_LONGSOAK_STRUCTS     aSoakStruct elements to use (default 0)
//	ADS_LONGSOAK_WHOLE       "1" also subscribes or reads the whole aSoakStruct array
//	ADS_LONGSOAK_BASE        counter array name (default GVL.aSoakCounter, .aSoakCounter on port 801)
//	ADS_LONGSOAK_CYCLE       notification cycle (default 10ms)
//	ADS_LONGSOAK_MODE        cycle, onchange, cycle2 or onchange2 (default cycle)
//	ADS_LONGSOAK_PLC_CYCLE   PLC task cycle that increments the counters (default 1ms)
//	ADS_LONGSOAK_MAXGAP      longest tolerated silence or standstill per tag (default 2s)
//	ADS_LONGSOAK_DROP_EVERY  forced connection drop interval in the reconnect test (default 2m)
//	ADS_LONGSOAK_NOHEARTBEAT "1" runs the session without its notification heartbeat
//	ADS_LONGSOAK_TASKMONITOR "1" enables WithTaskMonitor(10s)
//	ADS_LONGSOAK_RECOVERY    "observe" reports dead subscriptions but never re-subscribes
//	ADS_LONGSOAK_REPORT      progress line interval (default 1m)
//	ADS_LONGSOAK_PROBE       comma-separated symbols read on every progress line (default first counter)

type soakConfig struct {
	dur, cycle, plcCycle, maxGap, dropEvery, report time.Duration
	names                                           []string // every name read or subscribed
	structs                                         map[string]bool
	whole                                           string
	mode                                            TransMode
}

func soakSetup(t *testing.T) soakConfig {
	t.Helper()
	minutes := os.Getenv("ADS_LONGSOAK_MINUTES")
	if minutes == "" {
		t.Skip("ADS_LONGSOAK_MINUTES not set")
	}
	m, err := strconv.Atoi(minutes)
	if err != nil || m <= 0 {
		t.Fatalf("ADS_LONGSOAK_MINUTES=%q", minutes)
	}
	base := os.Getenv("ADS_LONGSOAK_BASE")
	if base == "" {
		base = boundPrefix() + "aSoakCounter"
	}
	n := 1000
	if v := os.Getenv("ADS_LONGSOAK_N"); v != "" {
		if n, err = strconv.Atoi(v); err != nil {
			t.Fatalf("ADS_LONGSOAK_N=%q", v)
		}
	}
	cfg := soakConfig{
		dur:       time.Duration(m) * time.Minute,
		cycle:     soakDuration(t, "ADS_LONGSOAK_CYCLE", 10*time.Millisecond),
		plcCycle:  soakDuration(t, "ADS_LONGSOAK_PLC_CYCLE", time.Millisecond),
		maxGap:    soakDuration(t, "ADS_LONGSOAK_MAXGAP", 2*time.Second),
		dropEvery: soakDuration(t, "ADS_LONGSOAK_DROP_EVERY", 2*time.Minute),
		report:    soakDuration(t, "ADS_LONGSOAK_REPORT", time.Minute),
	}
	for i := 1; i <= n; i++ {
		cfg.names = append(cfg.names, fmt.Sprintf("%s[%d]", base, i))
	}
	ns := 0
	if v := os.Getenv("ADS_LONGSOAK_STRUCTS"); v != "" {
		if ns, err = strconv.Atoi(v); err != nil {
			t.Fatalf("ADS_LONGSOAK_STRUCTS=%q", v)
		}
	}
	cfg.structs = map[string]bool{}
	for i := 1; i <= ns; i++ {
		name := fmt.Sprintf("%saSoakStruct[%d]", boundPrefix(), i)
		cfg.names = append(cfg.names, name)
		cfg.structs[symbolKey(name)] = true
	}
	if os.Getenv("ADS_LONGSOAK_WHOLE") == "1" {
		cfg.whole = boundPrefix() + "aSoakStruct"
		cfg.names = append(cfg.names, cfg.whole)
	}
	cfg.mode = soakMode(t)
	return cfg
}

func soakMode(t *testing.T) TransMode {
	t.Helper()
	switch v := os.Getenv("ADS_LONGSOAK_MODE"); v {
	case "", "cycle":
		return TransModeServerCycle
	case "onchange":
		return TransModeServerOnChange
	case "cycle2":
		return TransModeServerCycle2
	case "onchange2":
		return TransModeServerOnChange2
	default:
		t.Fatalf("ADS_LONGSOAK_MODE=%q", v)
		return 0
	}
}

func soakDuration(t *testing.T, key string, def time.Duration) time.Duration {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		t.Fatalf("%s=%q: %v", key, v, err)
	}
	return d
}

// tagStat is one counter's history. Gaps that span a disconnect are not
// counted as silence; the reconnect test measures those separately.
type tagStat struct {
	last, maxStep             int64
	seen                      bool
	lastAt, lastChange        time.Time
	lastPLC                   time.Time // PLC timestamp of the newest sample
	reordered                 int64     // samples older, by PLC timestamp, than one already delivered
	samples, backward, repeat int64
	bigSteps                  int64
	maxGap                    time.Duration
}

type soakStats struct {
	mu        sync.Mutex
	tags      map[string]*tagStat
	bigStep   int64
	maxGap    time.Duration
	lastDrop  time.Time
	inOutage  bool // samples buffered when the link went down arrive after lastDrop
	samples   int64
	parseErrs int64
	torn      int64 // struct samples whose members disagree with their nCounter
	reordered int64
	events    []string // the first few backward samples, in detail
	structs   map[string]bool
	whole     string
}

func newSoakStats(cfg soakConfig, cycle, plcCycle time.Duration) *soakStats {
	names := cfg.names
	s := &soakStats{tags: make(map[string]*tagStat, len(names)), structs: cfg.structs, whole: symbolKey(cfg.whole)}
	for _, n := range names {
		s.tags[symbolKey(n)] = &tagStat{}
	}
	// A step this far above cycle/plcCycle means samples went missing.
	s.bigStep = 3*int64(max(cycle/plcCycle, 1)) + 2
	return s
}

// record files one sample: a counter, a struct element or the whole struct
// array, each reduced to the counter it carries. plcTime is zero for polls.
func (s *soakStats) record(name, value string, at, plcTime time.Time) {
	key := symbolKey(name)
	v, ok, torn := int64(0), false, false
	switch {
	case key == s.whole && s.whole != "":
		v, ok, torn = wholeCounter(value)
	case s.structs[key]:
		v, ok, torn = structCounter(value)
	default:
		n, err := strconv.ParseInt(value, 10, 64)
		v, ok = n, err == nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.tags[key]
	if st == nil {
		return
	}
	if !ok {
		s.parseErrs++
		return
	}
	if torn {
		s.torn++
	}
	prevPLC := st.lastPLC
	if !plcTime.IsZero() {
		if plcTime.Before(st.lastPLC) {
			st.reordered++
			s.reordered++
		}
		st.lastPLC = plcTime
	}
	s.samples++
	st.samples++
	if !st.seen {
		st.seen, st.last, st.lastAt, st.lastChange = true, v, at, at
		return
	}
	if gap := at.Sub(st.lastChange); gap > st.maxGap && !s.inOutage && st.lastChange.After(s.lastDrop) {
		st.maxGap = gap
		s.maxGap = max(s.maxGap, gap)
	}
	switch step := v - st.last; {
	case step < 0:
		st.backward++
		if len(s.events) < 5 {
			s.events = append(s.events, fmt.Sprintf("%s: %d (plc %s) after %d (plc %s), %s after it",
				name, v, plcTime.Format("15:04:05.000000"), st.last, prevPLC.Format("15:04:05.000000"), at.Sub(st.lastAt)))
		}
	case step == 0:
		st.repeat++
	default:
		st.maxStep = max(st.maxStep, step)
		if step > s.bigStep {
			st.bigSteps++
		}
		st.lastChange = at
	}
	st.last, st.lastAt = v, at
}

// structCounter decodes one ST_SoakItem and checks every member against its
// nCounter; member names are matched case-insensitively (TC2 upper-cases them).
func structCounter(js string) (n int64, ok, torn bool) {
	var raw map[string]any
	if json.Unmarshal([]byte(js), &raw) != nil {
		return 0, false, false
	}
	return soakItem(raw)
}

func soakItem(raw map[string]any) (n int64, ok, torn bool) {
	m := lowerKeys(raw)
	c, isNum := m["ncounter"].(float64)
	if !isNum {
		return 0, false, false
	}
	n = int64(c)
	inner := lowerKeys(asMap(m["stinner"]))
	av := asMap(inner["av"])
	consistent := m["fvalue"] == float64(n)/2 &&
		m["bflag"] == (n%2 == 1) &&
		inner["na"] == float64(n%32768) &&
		inner["wb"] == float64(n%65536) &&
		len(av) == 4
	for k, v := range av {
		idx, err := strconv.Atoi(strings.Trim(k, `"[]`))
		consistent = consistent && err == nil && v == float64(n+int64(idx))
	}
	return n, true, !consistent
}

// wholeCounter decodes the whole aSoakStruct array: every element must be
// consistent and carry the same nCounter, or the sample was taken mid-write.
func wholeCounter(js string) (n int64, ok, torn bool) {
	var raw map[string]any
	if json.Unmarshal([]byte(js), &raw) != nil || len(raw) == 0 {
		return 0, false, false
	}
	first := true
	for _, el := range raw {
		c, elOK, elTorn := soakItem(asMap(el))
		if !elOK {
			return 0, false, false
		}
		torn = torn || elTorn
		if first {
			n, first = c, false
			continue
		}
		torn = torn || c != n
		n = min(n, c)
	}
	return n, true, torn
}

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func lowerKeys(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[strings.ToLower(k)] = v
	}
	return out
}

// stalled lists tags whose value has not moved for longer than maxGap now.
func (s *soakStats) stalled(now time.Time, maxGap time.Duration) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for k, st := range s.tags {
		if !st.seen || (now.Sub(st.lastChange) > maxGap && st.lastChange.After(s.lastDrop)) {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

type soakTotals struct {
	samples, backward, repeat, bigSteps, parseErrs, torn, reordered int64
	silentTags                                                      int
	maxGap                                                          time.Duration
}

func (s *soakStats) totals(maxGap time.Duration) soakTotals {
	s.mu.Lock()
	defer s.mu.Unlock()
	tot := soakTotals{samples: s.samples, parseErrs: s.parseErrs, torn: s.torn, reordered: s.reordered, maxGap: s.maxGap}
	for _, st := range s.tags {
		tot.backward += st.backward
		tot.repeat += st.repeat
		tot.bigSteps += st.bigSteps
		if st.maxGap > maxGap {
			tot.silentTags++
		}
	}
	return tot
}

// soakWatch logs one line a minute and samples the heap after a warm-up, so a
// leak shows as growth between that baseline and the end.
type soakWatch struct {
	start     time.Time
	baseHeap  uint64
	reconnect *int64
	mu        *sync.Mutex
}

func (w *soakWatch) line(t *testing.T, s *soakStats, cfg soakConfig, extra string) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	if w.baseHeap == 0 && time.Since(w.start) >= min(10*time.Minute, cfg.dur/6) {
		w.baseHeap = ms.HeapInuse
	}
	tot := s.totals(cfg.maxGap)
	w.mu.Lock()
	rc := *w.reconnect
	w.mu.Unlock()
	t.Logf("SOAK +%s samples=%d (%.0f/s) backward=%d reordered=%d bigSteps=%d torn=%d silentTags=%d maxGap=%s stalledNow=%d heap=%dMB goroutines=%d reconnects=%d %s",
		time.Since(w.start).Round(time.Second), tot.samples, float64(tot.samples)/time.Since(w.start).Seconds(),
		tot.backward, tot.reordered, tot.bigSteps, tot.torn, tot.silentTags, tot.maxGap.Round(time.Millisecond),
		len(s.stalled(time.Now(), cfg.maxGap)), ms.HeapInuse>>20, runtime.NumGoroutine(), rc, extra)
}

// soakVerdict fails the run on what must never happen in a steady soak.
func (w *soakWatch) soakVerdict(t *testing.T, s *soakStats, cfg soakConfig, allowReconnects bool) {
	tot := s.totals(cfg.maxGap)
	if tot.backward > 0 {
		t.Errorf("%d samples went backwards (%d of all samples arrived out of PLC timestamp order)", tot.backward, tot.reordered)
	}
	if tot.silentTags > 0 {
		t.Errorf("%d tags stood still for longer than %s (worst %s)", tot.silentTags, cfg.maxGap, tot.maxGap)
	}
	if st := s.stalled(time.Now(), cfg.maxGap); len(st) > 0 {
		t.Errorf("%d tags not moving at the end, e.g. %v", len(st), st[:min(5, len(st))])
	}
	if tot.parseErrs > 0 {
		t.Errorf("%d values did not parse as integers", tot.parseErrs)
	}
	w.mu.Lock()
	rc := *w.reconnect
	w.mu.Unlock()
	if rc > 0 && !allowReconnects {
		t.Errorf("session reconnected %d times during a steady soak", rc)
	}
	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	if w.baseHeap > 0 && ms.HeapInuse > 2*w.baseHeap+64<<20 {
		t.Errorf("heap grew from %dMB after warm-up to %dMB", w.baseHeap>>20, ms.HeapInuse>>20)
	}
	s.mu.Lock()
	for _, e := range s.events {
		t.Logf("SOAK backward: %s", e)
	}
	s.mu.Unlock()
	t.Logf("SOAK verdict: samples=%d repeats=%d bigSteps=%d (%.4f%%) torn=%d (reported, not failed) maxGap=%s heap %dMB→%dMB reconnects=%d",
		tot.samples, tot.repeat, tot.bigSteps, 100*float64(tot.bigSteps)/float64(max(tot.samples, 1)), tot.torn,
		tot.maxGap.Round(time.Millisecond), w.baseHeap>>20, ms.HeapInuse>>20, rc)
}

// soakSession connects with a reconnect counter and a timeout fit for 1000 names.
func soakSession(t *testing.T) (*Session, *soakWatch) {
	w := &soakWatch{start: time.Now(), reconnect: new(int64), mu: &sync.Mutex{}}
	opts := []SessionOption{WithRequestTimeout(30 * time.Second), WithOnReconnect(func() {
		w.mu.Lock()
		*w.reconnect++
		w.mu.Unlock()
	})}
	if os.Getenv("ADS_LONGSOAK_NOHEARTBEAT") == "1" {
		opts = append(opts, WithoutNotificationHeartbeat())
	}
	if os.Getenv("ADS_LONGSOAK_TASKMONITOR") == "1" {
		opts = append(opts, WithTaskMonitor(10*time.Second))
	}
	if os.Getenv("ADS_LONGSOAK_RECOVERY") == "observe" {
		opts = append(opts, WithHeartbeatRecovery(HeartbeatRecoveryObserve))
	}
	return setupConnection(t, opts...), w
}

// soakSubscribe registers every counter as its own subscription in cfg.mode
// and starts the consumer; it returns once every tag has delivered.
func soakSubscribe(t *testing.T, sess *Session, cfg soakConfig, s *soakStats) {
	ch := make(chan *Update, 1<<16)
	go soakConsume(ch, s) // draining must start before the first handle streams
	cfgs := make([]NotificationConfig, len(cfg.names))
	for i, n := range cfg.names {
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: cfg.mode, CycleTime: cfg.cycle, MaxDelay: cfg.cycle}
	}
	results, err := sess.AddSymbolNotifications(context.Background(), cfgs, ch)
	if err != nil {
		t.Fatalf("subscribe %d counters: %v", len(cfgs), err)
	}
	failed := 0
	for i, r := range results {
		if r.Skipped != nil || r.Error != ReturnCodeNoErrors {
			failed++
			if failed <= 3 {
				t.Errorf("subscribe %s: Skipped=%v Error=%v", cfg.names[i], r.Skipped, r.Error)
			}
		}
	}
	if failed > 0 {
		t.Fatalf("%d of %d subscriptions failed", failed, len(cfgs))
	}
	deadline := time.Now().Add(30 * time.Second)
	for len(s.stalled(time.Now(), time.Hour)) > 0 {
		if time.Now().After(deadline) {
			// Not fatal: the soak goes on, so a recovery from this can be observed.
			t.Errorf("%d of %d tags never delivered a first sample", len(s.stalled(time.Now(), time.Hour)), len(cfg.names))
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// soakConsume spreads samples over workers by tag, so decoding keeps up at
// high rates while each tag's samples stay in arrival order.
func soakConsume(ch chan *Update, s *soakStats) {
	const workers = 8
	shards := make([]chan *Update, workers)
	for i := range shards {
		shards[i] = make(chan *Update, 1<<14)
		go func(in chan *Update) {
			for u := range in {
				s.record(u.Variable, u.Value, time.Now(), u.TimeStamp)
			}
		}(shards[i])
	}
	for u := range ch {
		h := uint32(2166136261)
		for i := 0; i < len(u.Variable); i++ {
			c := u.Variable[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			h = (h ^ uint32(c)) * 16777619
		}
		shards[h%workers] <- u
	}
	for _, sh := range shards {
		close(sh)
	}
}

// Every counter subscribed for hours delivers rising values without stalls,
// reconnects or a growing heap.
func TestLongSoak_Subscribe(t *testing.T) {
	cfg := soakSetup(t)
	sess, w := soakSession(t)
	defer sess.Close()
	s := newSoakStats(cfg, cfg.cycle, cfg.plcCycle)
	soakSubscribe(t, sess, cfg, s)
	t.Logf("SOAK subscribe %d counters, %s, cycle %s, plc cycle %s, for %s", len(cfg.names), cfg.mode, cfg.cycle, cfg.plcCycle, cfg.dur)

	tick := time.NewTicker(cfg.report)
	defer tick.Stop()
	end := time.After(cfg.dur)
	probe := []string{cfg.names[0]}
	if v := os.Getenv("ADS_LONGSOAK_PROBE"); v != "" {
		probe = strings.Split(v, ",")
	}
	for {
		select {
		case <-tick.C:
			t0 := time.Now()
			vals, err := sess.ReadMultipleSymbols(context.Background(), probe)
			w.line(t, s, cfg, fmt.Sprintf("probeRead=%s err=%v probe=%v", time.Since(t0).Round(time.Millisecond), err, vals))
		case <-end:
			w.line(t, s, cfg, "end")
			w.soakVerdict(t, s, cfg, false)
			return
		}
	}
}

// Every counter polled back to back for hours rises without stalls; read
// latency is reported per batch of all counters.
func TestLongSoak_Poll(t *testing.T) {
	cfg := soakSetup(t)
	sess, w := soakSession(t)
	defer sess.Close()
	s := newSoakStats(cfg, cfg.cycle, cfg.plcCycle)
	s.bigStep = 1 << 62 // a poll's step depends on its own latency, not on the cycle
	ctx := context.Background()
	t.Logf("SOAK poll %d counters back to back for %s", len(cfg.names), cfg.dur)

	var lat []time.Duration
	var readErrs, itemErrs int64
	nextLine := time.Now().Add(cfg.report)
	stop := time.Now().Add(cfg.dur)
	for time.Now().Before(stop) {
		t0 := time.Now()
		vals, err := sess.ReadMultipleSymbols(ctx, cfg.names)
		at := time.Now()
		lat = append(lat, at.Sub(t0))
		if be := asBatchError(err); be != nil {
			itemErrs += int64(len(be.Items))
		}
		if err != nil && asBatchError(err) == nil {
			readErrs++
			s.mu.Lock()
			s.lastDrop = at
			s.mu.Unlock()
			time.Sleep(100 * time.Millisecond)
		}
		for n, v := range vals {
			s.record(n, v, at, time.Time{})
		}
		if at.After(nextLine) {
			p := latencyPercentiles(lat)
			w.line(t, s, cfg, fmt.Sprintf("reads=%d p50=%s p99=%s max=%s readErrs=%d itemErrs=%d", len(lat), p[0], p[1], p[2], readErrs, itemErrs))
			nextLine = at.Add(cfg.report)
		}
	}
	p := latencyPercentiles(lat)
	t.Logf("SOAK poll: %d reads of %d counters, latency p50=%s p99=%s max=%s, read errors %d, item errors %d",
		len(lat), len(cfg.names), p[0], p[1], p[2], readErrs, itemErrs)
	if readErrs > 0 || itemErrs > 0 {
		t.Errorf("%d failed reads and %d failed items", readErrs, itemErrs)
	}
	w.soakVerdict(t, s, cfg, false)
}

func latencyPercentiles(lat []time.Duration) [3]time.Duration {
	if len(lat) == 0 {
		return [3]time.Duration{}
	}
	sorted := slices.Clone(lat)
	slices.Sort(sorted)
	at := func(q float64) time.Duration { return sorted[int(q*float64(len(sorted)-1))].Round(time.Microsecond) }
	return [3]time.Duration{at(0.50), at(0.99), sorted[len(sorted)-1].Round(time.Microsecond)}
}

// Dropping the connection every few minutes: after each reconnect every
// counter resumes and keeps rising, within the resume window.
func TestLongSoak_Reconnect(t *testing.T) {
	cfg := soakSetup(t)
	sess, w := soakSession(t)
	defer sess.Close()
	s := newSoakStats(cfg, cfg.cycle, cfg.plcCycle)
	soakSubscribe(t, sess, cfg, s)
	t.Logf("SOAK reconnect: %d counters, a drop every %s, for %s", len(cfg.names), cfg.dropEvery, cfg.dur)

	var resumes []time.Duration
	stop := time.Now().Add(cfg.dur)
	for drop := 1; time.Now().Add(cfg.dropEvery).Before(stop); drop++ {
		time.Sleep(cfg.dropEvery)
		s.mu.Lock()
		before := make(map[string]int64, len(s.tags))
		for k, st := range s.tags {
			before[k] = st.last
		}
		s.lastDrop = time.Now()
		s.mu.Unlock()

		t0 := time.Now()
		sess.tx.connMu.Lock()
		sess.tx.connection.Close()
		sess.tx.connMu.Unlock()
		waitForReconnect(t, sess, 60*time.Second)
		lagging := soakAwaitResume(s, before, 30*time.Second)
		resumes = append(resumes, time.Since(t0))
		if len(lagging) > 0 {
			t.Errorf("drop %d: %d tags did not resume within 30s, e.g. %v", drop, len(lagging), lagging[:min(5, len(lagging))])
		}
		w.line(t, s, cfg, fmt.Sprintf("drop=%d resumed=%s", drop, resumes[len(resumes)-1].Round(time.Millisecond)))
	}
	p := latencyPercentiles(resumes)
	t.Logf("SOAK reconnect: %d drops, all tags resumed after p50=%s p99=%s max=%s", len(resumes), p[0], p[1], p[2])
	w.soakVerdict(t, s, cfg, true)
}

// Network outages through a proxy: alternately cut the connections and
// blackhole the link, then require every tag to resume once it is back.
func TestLongSoak_Outage(t *testing.T) {
	cfg := soakSetup(t)
	host, target := linkLossTarget(t)
	p := startTCPProxy(t, net.JoinHostPort(host, "48898"))
	sess := linkLossSession(t, p, target)
	if err := sess.Connect(context.Background()); err != nil {
		t.Fatalf("Connect through %s: %v", p, err)
	}
	w := &soakWatch{start: time.Now(), reconnect: new(int64), mu: &sync.Mutex{}}
	s := newSoakStats(cfg, cfg.cycle, cfg.plcCycle)
	soakSubscribe(t, sess, cfg, s)
	outages := []struct {
		kind string
		hold time.Duration
	}{{"cut", 0}, {"blackhole", 20 * time.Second}, {"blackhole", 60 * time.Second}}
	t.Logf("SOAK outage: %d counters, an outage every %s, for %s", len(cfg.names), cfg.dropEvery, cfg.dur)

	var resumes []time.Duration
	stop := time.Now().Add(cfg.dur)
	for n := 0; time.Now().Add(cfg.dropEvery).Before(stop); n++ {
		time.Sleep(cfg.dropEvery)
		o := outages[n%len(outages)]
		s.mu.Lock()
		before := make(map[string]int64, len(s.tags))
		for k, st := range s.tags {
			before[k] = st.last
		}
		s.lastDrop = time.Now()
		s.inOutage = true
		s.mu.Unlock()

		if o.kind == "cut" {
			p.cut()
		} else {
			p.blackhole()
			time.Sleep(o.hold)
		}
		t0 := time.Now()
		p.restore()
		lagging := soakAwaitResume(s, before, 90*time.Second)
		// The outage lasts until every tag has resumed, which soakAwaitResume judges:
		// samples in flight around the cut and the restore must not count as gaps.
		s.mu.Lock()
		s.lastDrop = time.Now()
		s.inOutage = false
		s.mu.Unlock()
		resumes = append(resumes, time.Since(t0))
		if len(lagging) > 0 {
			t.Errorf("outage %d (%s %s): %d tags did not resume within 90s of the link coming back, e.g. %v",
				n+1, o.kind, o.hold, len(lagging), lagging[:min(5, len(lagging))])
		}
		w.line(t, s, cfg, fmt.Sprintf("outage=%d %s hold=%s resumed=%s", n+1, o.kind, o.hold, resumes[len(resumes)-1].Round(time.Millisecond)))
	}
	pc := latencyPercentiles(resumes)
	t.Logf("SOAK outage: %d outages, all tags resumed after the link returned: p50=%s p99=%s max=%s", len(resumes), pc[0], pc[1], pc[2])
	w.soakVerdict(t, s, cfg, true)
}

// soakAwaitResume waits until every tag has passed its pre-drop value and
// returns the ones that did not within timeout.
func soakAwaitResume(s *soakStats, before map[string]int64, timeout time.Duration) []string {
	deadline := time.Now().Add(timeout)
	for {
		var lagging []string
		s.mu.Lock()
		for k, st := range s.tags {
			if st.last <= before[k] {
				lagging = append(lagging, k)
			}
		}
		s.mu.Unlock()
		if len(lagging) == 0 || time.Now().After(deadline) {
			slices.Sort(lagging)
			return lagging
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// The decoders accept both spellings of the members and flag a torn sample.
func TestLongSoakDecoders(t *testing.T) {
	tc2 := `{"BFLAG":false,"FVALUE":62495,"NCOUNTER":124990,"STINNER":{"AV":{"\"[0]\"":124990,"\"[1]\"":124991,"\"[2]\"":124992,"\"[3]\"":124993},"NA":26686,"WB":59454}}`
	tc3 := `{"bFlag":true,"fValue":1345325.5,"nCounter":2690651,"stInner":{"aV":{"\"[0]\"":2690651,"\"[1]\"":2690652,"\"[2]\"":2690653,"\"[3]\"":2690654},"nA":3675,"wB":3675}}`
	tornItem := strings.Replace(tc3, `"nA":3675`, `"nA":3674`, 1)
	for name, tc := range map[string]struct {
		js       string
		n        int64
		ok, torn bool
	}{
		"tc2":  {tc2, 124990, true, false},
		"tc3":  {tc3, 2690651, true, false},
		"torn": {tornItem, 2690651, true, true},
		"junk": {`{"x":1}`, 0, false, false},
	} {
		n, ok, torn := structCounter(tc.js)
		if n != tc.n || ok != tc.ok || torn != tc.torn {
			t.Errorf("%s: structCounter = %d,%v,%v want %d,%v,%v", name, n, ok, torn, tc.n, tc.ok, tc.torn)
		}
	}
	whole := `{"\"[1]\"":` + tc2 + `,"\"[2]\"":` + tc2 + `}`
	if n, ok, torn := wholeCounter(whole); n != 124990 || !ok || torn {
		t.Errorf("whole consistent = %d,%v,%v", n, ok, torn)
	}
	mixed := `{"\"[1]\"":` + tc2 + `,"\"[2]\"":` + strings.ReplaceAll(tc2, "12499", "12498") + `}`
	if _, ok, torn := wholeCounter(mixed); !ok || !torn {
		t.Errorf("whole with two counters: ok=%v torn=%v, want ok and torn", ok, torn)
	}
}
