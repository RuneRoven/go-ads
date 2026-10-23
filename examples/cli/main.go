// Example CLI — selector for two demos:
//
//  1. Session demo: interactive REPL over a managed Session — cache,
//     auto-reconnect, online-change handling, persistent notifications,
//     live Stale-flag observation.
//
//  2. Client demo: raw Client (no cache, no reconnect) — single-shot
//     protocol-level inspection. Demonstrates ReadDeviceInfo, ReadState,
//     GetSymbolInfoByName, raw Read by handle.
//
// Connection parameters are read from environment variables — same set
// for both demos:
//
//	ADS_PLC_IP        target PLC IP (default: 192.168.1.100)
//	ADS_TARGET_AMS    target AMS NetID (default: 5.1.2.3.1.1)
//	ADS_TARGET_PORT   target AMS port (default: 851)
//	ADS_LOCAL_AMS     local AMS NetID ("auto" = derive from local IP)
//	ADS_LOCAL_PORT    local AMS port (default: 10500)
//	ADS_SYMBOL_NAME   symbol used for client demo (default: MAIN.bCounter)
//	ADS_ROUTE_USER    optional — register route on PLC if set
//	ADS_ROUTE_PASS    optional — paired with ADS_ROUTE_USER
//	ADS_ROUTE_NAME    optional — route display name (default: go-ads-example)
//	ADS_LOAD_SYMBOLS  "on" loads the whole symbol table at start (default: on demand)
//	ADS_BATCH_HANDLES "off" resolves names one request at a time (default: batched)
//
// Session tuning (ADS_SILENCE_TIMEOUT, ADS_HEARTBEAT_RECOVERY, ADS_STATE_WATCH)
// is described in README.md.
package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	ads "github.com/RuneRoven/go-ads/v2"
)

func main() {
	os.Exit(run())
}

// run holds the body of main so deferred cleanups (signal context cancel)
// fire before exit — using os.Exit directly in main bypasses defers.
func run() int {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	mode := selectMode()

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	switch mode {
	case "session":
		if err := runSessionDemo(ctx, logger); err != nil {
			logger.Error("session demo failed", "error", err)
			return 1
		}
	case "client":
		if err := runClientDemo(ctx, logger); err != nil {
			logger.Error("client demo failed", "error", err)
			return 1
		}
	default:
		for _, d := range extraDemos {
			if d.key != mode {
				continue
			}
			if err := d.run(ctx, logger); err != nil {
				logger.Error(d.key+" demo failed", "error", err)
				return 1
			}
		}
	}
	return 0
}

// extraDemo is a demo compiled in by a build tag; it adds itself to extraDemos.
type extraDemo struct {
	key, label string
	run        func(context.Context, *slog.Logger) error
}

var extraDemos []extraDemo

// selectMode prompts the user to pick a demo. Honours ADS_DEMO=session|client
// (or an extra demo's key) to skip the prompt for scripted runs.
func selectMode() string {
	v := strings.ToLower(os.Getenv("ADS_DEMO"))
	if v == "session" || v == "client" {
		return v
	}
	for _, d := range extraDemos {
		if v == d.key {
			return v
		}
	}
	fmt.Println("go-ads example CLI")
	fmt.Println()
	fmt.Println("  1) Session demo     — managed wrapper (cache, auto-reconnect, REPL)")
	fmt.Println("  2) Client demo      — raw RPC (no cache, no reconnect)")
	for i, d := range extraDemos {
		fmt.Printf("  %d) %s\n", i+3, d.label)
	}
	fmt.Println()
	fmt.Print("Select: ")
	r := bufio.NewReader(os.Stdin)
	line, err := r.ReadString('\n')
	if err != nil {
		fmt.Println("read error:", err)
		os.Exit(1)
	}
	choice := strings.TrimSpace(line)
	switch choice {
	case "1", "session", "s":
		return "session"
	case "2", "client", "c":
		return "client"
	default:
		for i, d := range extraDemos {
			if choice == strconv.Itoa(i+3) || choice == d.key {
				return d.key
			}
		}
		fmt.Println("unknown selection")
		os.Exit(1)
		return ""
	}
}

// ----- Session demo (interactive REPL) --------------------------------------

// repl holds shared state for the REPL command loop.
type repl struct {
	sess    *ads.Session
	ctx     context.Context
	logger  *slog.Logger
	updates chan *ads.Update
	subs    map[uint32]string // handle -> symbol name (for unsub + state output)
}

func runSessionDemo(ctx context.Context, logger *slog.Logger) error {
	ip, targetAMS, targetPort, localAMS, localPort, _, routeName, routeUser, routePass := readEnv()

	// Buffer chosen large enough to absorb bursts when REPL is mid-input.
	updates := make(chan *ads.Update, 128)

	opts := []ads.SessionOption{
		ads.WithLogger(logger),
		ads.WithAutoReconnect(true),
		ads.WithOnDisconnect(func() {
			fmt.Println("\n[session] transport dropped — auto-reconnect will retry")
		}),
		ads.WithOnReconnect(func() {
			fmt.Println("\n[session] reconnected — cache + notifications restored")
		}),
		ads.WithSymbolVersionStrategy(ads.SymbolVersionAutoReload),
		ads.WithOnSymbolVersionChanged(func(reason ads.Reason) {
			// Surface DP-1 events live so the user sees online-change detection.
			fmt.Printf("\n[online-change] reason=%s\n", reason)
		}),
		ads.WithRequestTimeout(5 * time.Second),
	}

	// How long subscriptions may be quiet before the session treats them as dead;
	// the duration form of WithNotificationHeartbeat's "missed" argument.
	if d := getEnvDurationOrDefault("ADS_SILENCE_TIMEOUT", 0); d > 0 {
		opts = append(opts, ads.WithNotificationSilenceTimeout(d))
		fmt.Printf("[session] notification silence timeout %v\n", d)
	}
	// What happens when that silence runs out: re-subscribe at once (default),
	// wait for a second silent window (confirm), or only report (observe).
	switch strings.ToLower(os.Getenv("ADS_HEARTBEAT_RECOVERY")) {
	case "confirm":
		opts = append(opts, ads.WithHeartbeatRecovery(ads.HeartbeatRecoveryConfirm))
		fmt.Println("[session] heartbeat recovery: confirm (two silent windows before re-subscribing)")
	case "observe":
		opts = append(opts, ads.WithHeartbeatRecovery(ads.HeartbeatRecoveryObserve))
		fmt.Println("[session] heartbeat recovery: observe (report only; this demo will not re-subscribe)")
	case "", "immediate":
		// library default
	default:
		fmt.Printf("[session] unknown ADS_HEARTBEAT_RECOVERY=%q, using the default\n", os.Getenv("ADS_HEARTBEAT_RECOVERY"))
	}
	if o := stateWatchOption(); o != nil {
		opts = append(opts, o)
	}
	if strings.EqualFold(os.Getenv("ADS_BATCH_HANDLES"), "off") {
		opts = append(opts, ads.WithoutBatchHandleAcquisition())
		fmt.Println("[session] batched handle acquisition off: one request per name")
	}
	if routeUser != "" {
		opts = append(opts, ads.WithRoute(routeName, routeUser, routePass))
	}
	target, err := ads.NewAMSAddress(targetAMS, uint16(targetPort))
	if err != nil {
		return fmt.Errorf("invalid target AMS: %w", err)
	}
	opts = append(opts, ads.WithLocalAMS(ads.AMSAddress{Port: uint16(localPort)}))
	if localAMS != "auto" && localAMS != "" {
		local, err := ads.NewAMSAddress(localAMS, uint16(localPort))
		if err != nil {
			return fmt.Errorf("invalid local AMS: %w", err)
		}
		opts = append(opts, ads.WithLocalAMS(local))
	}

	sess, err := ads.NewSession(ctx, ads.AMSEndpoint{IP: ip, Port: 48898, AMS: target}, opts...)
	if err != nil {
		return fmt.Errorf("NewSession: %w", err)
	}
	defer sess.Close()

	if err := sess.Connect(ctx); err != nil {
		// Branch on the verdict, not the message: never served points at route,
		// NetID or port; dropped after serving means the route was fine.
		switch {
		case errors.Is(err, ads.ErrEstablishedDropped):
			fmt.Println("[session] the connection was serving and then dropped — not a route problem")
		case errors.Is(err, ads.ErrRouteNotServed):
			fmt.Println("[session] the PLC never served this connection — check route, NetID, credentials and AMS port")
		}
		return fmt.Errorf("connect: %w", err)
	}
	fmt.Printf("[session] connected plc=%s ams=%s\n", ip, targetAMS)

	// Without the table, names and datatypes resolve on demand, in batches, the
	// first time they are used; list and browse need the table.
	startSymbols(ctx, sess)

	r := &repl{
		sess:    sess,
		ctx:     ctx,
		logger:  logger,
		updates: updates,
		subs:    make(map[uint32]string),
	}

	// Notification printer — single goroutine drains the shared channel and
	// prints with a newline prefix to keep the prompt readable.
	notifyDone := make(chan struct{})
	go r.notifyLoop(notifyDone)

	// Graceful shutdown on SIGINT/SIGTERM: close stdin to unblock ReadString.
	go func() {
		<-ctx.Done()
		fmt.Println("\n[session] shutdown signal received")
		_ = os.Stdin.Close()
	}()

	r.loop()

	close(updates)
	<-notifyDone
	return nil
}

// stateWatchOption: the runtime-state (RUN/CONFIG) poll, independent of the
// heartbeat; faster, slower, or off. Nil keeps the library default.
func stateWatchOption() ads.SessionOption {
	v := os.Getenv("ADS_STATE_WATCH")
	if strings.EqualFold(v, "off") {
		fmt.Println("[session] runtime state watch disabled")
		return ads.WithoutRuntimeStateWatch()
	}
	d := getEnvDurationOrDefault("ADS_STATE_WATCH", 0)
	if d <= 0 {
		return nil
	}
	fmt.Printf("[session] runtime state watch every %v\n", d)
	return ads.WithRuntimeStateWatch(d)
}

func startSymbols(ctx context.Context, sess *ads.Session) {
	if !strings.EqualFold(os.Getenv("ADS_LOAD_SYMBOLS"), "on") {
		fmt.Println("[session] symbols resolve on demand; 'load' fetches the table for list and browse")
		return
	}
	loadTable(ctx, sess)
}

func loadTable(ctx context.Context, sess *ads.Session) {
	t0 := time.Now()
	if err := sess.LoadSymbols(ctx); err != nil {
		fmt.Printf("[session] LoadSymbols failed: %v (on-demand resolve still works)\n", err)
		return
	}
	syms, _ := sess.ListSymbols()
	fmt.Printf("[session] symbol table loaded (%d symbols, %s)\n", len(syms), time.Since(t0).Round(time.Millisecond))
}

func (r *repl) notifyLoop(done chan struct{}) {
	defer close(done)
	for u := range r.updates {
		if u.Stale != nil {
			fmt.Printf("\n[notify] *STALE* symbol=%s value=%s reason=%s ts=%s\n",
				u.Variable, u.Value, u.Stale.Reason, u.TimeStamp.Format(time.RFC3339Nano))
		} else {
			fmt.Printf("\n[notify] %s = %s (ts=%s)\n",
				u.Variable, u.Value, u.TimeStamp.Format("15:04:05.000"))
		}
	}
}

func (r *repl) loop() {
	in := bufio.NewReader(os.Stdin)
	printHelp()
	for {
		fmt.Print("ads> ")
		line, err := in.ReadString('\n')
		if err != nil {
			// EOF / stdin closed (SIGINT) → exit cleanly.
			fmt.Println()
			return
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		cmd := strings.ToLower(fields[0])
		args := fields[1:]

		switch cmd {
		case "help", "?":
			printHelp()
		case "quit", "exit":
			return
		case "state":
			r.cmdState()
		case "list":
			r.cmdList(args)
		case "browse":
			r.cmdBrowse(args)
		case "read":
			r.cmdRead(args)
		case "write":
			r.cmdWrite(args)
		case "info":
			r.cmdInfo(args)
		case "sub":
			r.cmdSub(args)
		case "unsub":
			r.cmdUnsub(args)
		case "load":
			loadTable(r.ctx, r.sess)
		case "reload":
			r.cmdReload()
		case "slow-load":
			r.cmdSlowLoad(args)
		default:
			fmt.Printf("unknown command: %s (type 'help')\n", cmd)
		}
	}
}

func printHelp() {
	fmt.Println("Commands:")
	fmt.Println("  list [prefix]              List cached symbols (optionally filtered)")
	fmt.Println("  browse [path]              Browse symbol hierarchy at path (default: root)")
	fmt.Println("  read <symbol> [symbol...]  Read values; several names go in one batch")
	fmt.Println("  write <symbol> <value>     Write value to symbol (structs and arrays as JSON)")
	fmt.Println("  write <sym>=<val> ...      Write several values in one batch")
	fmt.Println("  info <symbol>              Show DataType/Length/Group/Offset/Comment")
	fmt.Println("  sub <symbol> [symbol...]   Subscribe to on-change notifications, batched")
	fmt.Println("  unsub <handle>             Delete notification by handle")
	fmt.Println("  load                       Load the whole symbol table (LoadSymbols)")
	fmt.Println("  reload                     RefreshSymbols (manual reload if version changed)")
	fmt.Println("  slow-load [chunk] [delay]  Reload via chunked download (default: 4096 bytes, 100ms)")
	fmt.Println("  state                      Show session state + cache + subscription counts")
	fmt.Println("  help / ?                   Show this help")
	fmt.Println("  quit / exit                Graceful shutdown")
	fmt.Println()
}

func (r *repl) cmdState() {
	fmt.Printf("  IsClosed:       %v\n", r.sess.IsClosed())
	fmt.Printf("  IsDisconnected: %v\n", r.sess.IsDisconnected())
	table := "not loaded (on demand; 'load' fetches it)"
	if syms, err := r.sess.ListSymbols(); err == nil {
		table = fmt.Sprintf("%d symbols", len(syms))
	}
	fmt.Printf("  symbol table:   %s\n", table)
	fmt.Printf("  active subs:    %d\n", len(r.subs))
	if len(r.subs) > 0 {
		// Stable order for readable output.
		handles := make([]uint32, 0, len(r.subs))
		for h := range r.subs {
			handles = append(handles, h)
		}
		sort.Slice(handles, func(i, j int) bool { return handles[i] < handles[j] })
		for _, h := range handles {
			fmt.Printf("    handle=%d symbol=%s\n", h, r.subs[h])
		}
	}
}

func (r *repl) cmdList(args []string) {
	syms, err := r.sess.ListSymbols()
	if err != nil {
		fmt.Printf("  error: %v\n", err)
		return
	}
	prefix := ""
	if len(args) > 0 {
		prefix = strings.ToLower(args[0])
	}
	names := make([]string, 0, len(syms))
	for name := range syms {
		if prefix == "" || strings.Contains(strings.ToLower(name), prefix) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	fmt.Printf("  symbols (%d shown / %d total):\n", len(names), len(syms))
	for _, n := range names {
		s := syms[n]
		fmt.Printf("    %-50s type=%-20s size=%d\n", n, s.DataType, s.Length)
	}
}

func (r *repl) cmdBrowse(args []string) {
	path := ""
	if len(args) > 0 {
		path = args[0]
	}
	entries, err := r.sess.BrowseSymbols(path)
	if err != nil {
		fmt.Printf("  error: %v\n", err)
		return
	}
	if path == "" {
		fmt.Printf("  root (%d entries):\n", len(entries))
	} else {
		fmt.Printf("  children of %s (%d entries):\n", path, len(entries))
	}
	for _, e := range entries {
		more := ""
		if e.HasChildren {
			more = " [+]"
		}
		fmt.Printf("    %-45s type=%-20s size=%d%s\n", e.FullName, e.DataType, e.Size, more)
	}
}

func (r *repl) cmdRead(args []string) {
	if len(args) < 1 {
		fmt.Println("  usage: read <symbol> [symbol...]")
		return
	}
	t0 := time.Now()
	vals, err := r.sess.ReadMultipleSymbols(r.ctx, args)
	var be *ads.BatchError
	if err != nil && !errors.As(err, &be) {
		fmt.Printf("  error: %v\n", err)
		return
	}
	for _, name := range args {
		if v, ok := vals[name]; ok {
			fmt.Printf("  %s = %s\n", name, v)
		}
	}
	printBatchFailures(be)
	if len(args) > 1 {
		fmt.Printf("  (%d names in %s)\n", len(args), time.Since(t0).Round(time.Millisecond))
	}
}

// printBatchFailures lists the items of a batch call that produced no value.
func printBatchFailures(be *ads.BatchError) {
	if be == nil {
		return
	}
	for _, it := range be.Items {
		fmt.Printf("  failed: %s\n", it)
	}
}

func (r *repl) cmdWrite(args []string) {
	if len(args) >= 1 && strings.Contains(args[0], "=") {
		r.cmdWriteMany(args)
		return
	}
	if len(args) < 2 {
		fmt.Println("  usage: write <symbol> <value>  |  write <sym>=<val> ...")
		return
	}
	name := args[0]
	// Re-join the rest so quoted strings with spaces survive (best-effort).
	value := strings.Join(args[1:], " ")
	if err := r.sess.WriteToSymbol(r.ctx, name, value); err != nil {
		fmt.Printf("  error: %v\n", err)
		return
	}
	fmt.Printf("  wrote %s = %s\n", name, value)
	// Read-back confirms what the PLC observed (and exercises invalidation).
	if back, err := r.sess.ReadFromSymbol(r.ctx, name); err == nil {
		fmt.Printf("  confirmed: %s = %s\n", name, back)
	}
}

func (r *repl) cmdWriteMany(args []string) {
	values := make(map[string]string, len(args))
	for _, a := range args {
		name, value, ok := strings.Cut(a, "=")
		if !ok || name == "" {
			fmt.Printf("  bad pair %q, want <symbol>=<value>\n", a)
			return
		}
		values[name] = value
	}
	codes, err := r.sess.WriteMultipleSymbols(r.ctx, values)
	var be *ads.BatchError
	if err != nil && !errors.As(err, &be) {
		fmt.Printf("  error: %v\n", err)
		return
	}
	for name, code := range codes {
		if code == ads.ReturnCodeNoErrors {
			fmt.Printf("  wrote %s = %s\n", name, values[name])
		}
	}
	printBatchFailures(be)
}

func (r *repl) cmdInfo(args []string) {
	if len(args) < 1 {
		fmt.Println("  usage: info <symbol>")
		return
	}
	name := args[0]
	v, err := r.sess.GetSymbol(r.ctx, name)
	if err != nil {
		fmt.Printf("  error: %v\n", err)
		return
	}
	fmt.Printf("  Name:     %s\n", v.FullName)
	fmt.Printf("  DataType: %s\n", v.DataType)
	fmt.Printf("  Length:   %d\n", v.Length)
	fmt.Printf("  Group:    0x%X\n", v.Group)
	fmt.Printf("  Offset:   0x%X\n", v.Offset)
	fmt.Printf("  Handle:   %d\n", v.Handle)
	fmt.Printf("  BaseType: %d (%s)\n", uint32(v.BaseType), baseTypeName(uint32(v.BaseType)))
	if v.Comment != "" {
		fmt.Printf("  Comment:  %s\n", v.Comment)
	}
}

func (r *repl) cmdSub(args []string) {
	if len(args) < 1 {
		fmt.Println("  usage: sub <symbol> [symbol...]")
		return
	}
	cfgs := make([]ads.NotificationConfig, 0, len(args))
	for _, name := range args {
		cfgs = append(cfgs, ads.NotificationConfig{
			SymbolName:       name,
			MaxDelay:         100 * time.Millisecond,
			CycleTime:        100 * time.Millisecond,
			TransmissionMode: ads.TransModeServerOnChange,
		})
	}
	results, err := r.sess.AddSymbolNotifications(r.ctx, cfgs, r.updates)
	if err != nil {
		fmt.Printf("  error: %v\n", err)
		return
	}
	for i, res := range results {
		name := cfgs[i].SymbolName
		switch {
		case res.Skipped != nil:
			fmt.Printf("  failed: %s (%v)\n", name, res.Skipped)
		case res.Error != ads.ReturnCodeNoErrors:
			fmt.Printf("  failed: %s (code 0x%X)\n", name, uint32(res.Error))
		default:
			r.subs[res.Handle] = name
			fmt.Printf("  subscribed: symbol=%s handle=%d\n", name, res.Handle)
		}
	}
}

func (r *repl) cmdUnsub(args []string) {
	if len(args) < 1 {
		fmt.Println("  usage: unsub <handle>")
		return
	}
	h, err := strconv.ParseUint(args[0], 10, 32)
	if err != nil {
		fmt.Printf("  invalid handle: %v\n", err)
		return
	}
	handle := uint32(h)
	if err := r.sess.DeleteDeviceNotification(r.ctx, handle); err != nil {
		fmt.Printf("  error: %v\n", err)
		return
	}
	name := r.subs[handle]
	delete(r.subs, handle)
	fmt.Printf("  unsubscribed: handle=%d symbol=%s\n", handle, name)
}

func (r *repl) cmdReload() {
	if err := r.sess.RefreshSymbols(r.ctx); err != nil {
		fmt.Printf("  error: %v\n", err)
		return
	}
	syms, _ := r.sess.ListSymbols()
	fmt.Printf("  reload complete (%d symbols)\n", len(syms))
}

// cmdSlowLoad invokes Session.LoadSymbolsSlow for chunked symbol download.
// Useful for large symbol tables on slow PLCs where single-shot LoadSymbols
// times out or disrupts the real-time task.
//
// Usage: slow-load [chunkSize] [delayMs]
//
// Defaults: 4096 bytes per chunk, 100ms between chunks.
func (r *repl) cmdSlowLoad(args []string) {
	cfg := ads.SlowDiscoveryConfig{
		ChunkSize:  4096,
		ChunkDelay: 100 * time.Millisecond,
	}
	if len(args) >= 1 {
		if v, err := strconv.ParseUint(args[0], 10, 32); err == nil {
			cfg.ChunkSize = uint32(v)
		} else {
			fmt.Printf("  invalid chunkSize %q: %v\n", args[0], err)
			return
		}
	}
	if len(args) >= 2 {
		if v, err := strconv.Atoi(args[1]); err == nil {
			cfg.ChunkDelay = time.Duration(v) * time.Millisecond
		} else {
			fmt.Printf("  invalid delayMs %q: %v\n", args[1], err)
			return
		}
	}
	fmt.Printf("  loading symbols (chunkSize=%d, delay=%s)...\n", cfg.ChunkSize, cfg.ChunkDelay)
	if err := r.sess.LoadSymbolsSlow(r.ctx, cfg); err != nil {
		fmt.Printf("  slow-load failed: %v\n", err)
		return
	}
	syms, _ := r.sess.ListSymbols()
	fmt.Printf("  slow-load complete (%d symbols)\n", len(syms))
}

// baseTypeName maps an ADST_ code to its IEC name for the info command.
// Returns "" for composite/unknown — caller's printf hides the label cleanly.
func baseTypeName(code uint32) string {
	switch code {
	case 33:
		return "BOOL"
	case 16:
		return "SINT"
	case 17:
		return "USINT/BYTE"
	case 2:
		return "INT"
	case 18:
		return "UINT/WORD"
	case 3:
		return "DINT"
	case 19:
		return "UDINT/DWORD"
	case 4:
		return "REAL"
	case 5:
		return "LREAL"
	case 20:
		return "LINT"
	case 21:
		return "ULINT"
	case 30:
		return "STRING"
	case 31:
		return "WSTRING"
	default:
		return "composite/unknown"
	}
}

// ----- Client demo (single-shot, unchanged) ---------------------------------

func runClientDemo(ctx context.Context, logger *slog.Logger) error {
	ip, targetAMS, targetPort, localAMS, localPort, symbolName, _, _, _ := readEnv()

	target, err := parseAMS(targetAMS, uint16(targetPort))
	if err != nil {
		return fmt.Errorf("parse target AMS: %w", err)
	}
	source, err := parseAMS(localAMS, uint16(localPort))
	if err != nil {
		// "auto" / "" → leave NetID zero; caller is responsible for a sane source.
		source = ads.AMSAddress{Port: uint16(localPort)}
	}

	c, err := ads.Dial(ip, 48898, target, source, 5*time.Second,
		ads.WithClientLogger(logger),
		ads.WithOnDrop(func() {
			logger.Warn("client: transport dropped (no auto-reconnect — Session does that)")
		}),
	)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = c.Close() }()
	logger.Info("client: dialed", "plc", ip, "ams", targetAMS)

	if info, err := c.ReadDeviceInfo(ctx); err != nil {
		logger.Warn("ReadDeviceInfo failed", "error", err)
	} else {
		name := strings.TrimRight(string(info.DeviceName[:]), "\x00")
		logger.Info("client: device info",
			"name", name,
			"version", fmt.Sprintf("%d.%d.%d", info.Major, info.Minor, info.Version))
	}

	if state, err := c.ReadState(ctx); err != nil {
		logger.Warn("ReadState failed", "error", err)
	} else {
		logger.Info("client: ads state", "ads", state.ADSState, "device", state.DeviceState)
	}

	sym, err := c.GetSymbolInfoByName(ctx, symbolName)
	if err != nil {
		logger.Warn("GetSymbolInfoByName failed", "symbol", symbolName, "error", err)
		return nil
	}
	logger.Info("client: symbol info",
		"symbol", sym.Name,
		"group", fmt.Sprintf("0x%X", sym.Group),
		"offset", fmt.Sprintf("0x%X", sym.Offset),
		"length", sym.Length,
		"type", sym.DataType)

	handleBytes, err := c.WriteRead(ctx, uint32(ads.GroupSymbolHandleByName), 0, 4, []byte(symbolName))
	if err != nil {
		logger.Warn("resolve handle failed", "symbol", symbolName, "error", err)
		return nil
	}
	if len(handleBytes) != 4 {
		return fmt.Errorf("unexpected handle length: %d", len(handleBytes))
	}
	handle := binary.LittleEndian.Uint32(handleBytes)
	defer func() {
		hb := make([]byte, 4)
		binary.LittleEndian.PutUint32(hb, handle)
		_ = c.Write(ctx, uint32(ads.GroupSymbolReleaseHandle), 0, hb)
	}()

	data, err := c.Read(ctx, uint32(ads.GroupSymbolValueByHandle), handle, sym.Length)
	if err != nil {
		logger.Warn("raw Read failed", "symbol", symbolName, "error", err)
		return nil
	}
	logger.Info("client: raw read",
		"symbol", symbolName,
		"bytes", fmt.Sprintf("% X", data),
		"length", len(data))

	return nil
}

// ----- shared helpers -------------------------------------------------------

func readEnv() (ip, targetAMS string, targetPort int, localAMS string, localPort int, symbolName, routeName, routeUser, routePass string) {
	ip = getEnvOrDefault("ADS_PLC_IP", "192.168.1.100")
	targetAMS = getEnvOrDefault("ADS_TARGET_AMS", "5.1.2.3.1.1")
	targetPort = getEnvIntOrDefault("ADS_TARGET_PORT", 851)
	localAMS = getEnvOrDefault("ADS_LOCAL_AMS", "auto")
	localPort = getEnvIntOrDefault("ADS_LOCAL_PORT", 10500)
	symbolName = getEnvOrDefault("ADS_SYMBOL_NAME", "MAIN.bCounter")
	routeName = getEnvOrDefault("ADS_ROUTE_NAME", "go-ads-example")
	routeUser = os.Getenv("ADS_ROUTE_USER")
	routePass = os.Getenv("ADS_ROUTE_PASS")
	return
}

func getEnvOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// getEnvDurationOrDefault reads a Go duration ("30s", "2m"). An unparseable value
// falls back to the default rather than failing the demo: this is an example, and
// a typo in an optional knob should not stop it connecting.
func getEnvDurationOrDefault(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
		fmt.Printf("[session] %s=%q is not a duration, using %v\n", key, os.Getenv(key), def)
	}
	return def
}

func getEnvIntOrDefault(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// parseAMS converts "a.b.c.d.e.f" + port into an AMSAddress.
func parseAMS(s string, port uint16) (ads.AMSAddress, error) {
	var a ads.AMSAddress
	parts := strings.Split(s, ".")
	if len(parts) != 6 {
		return a, fmt.Errorf("AMS NetID %q: expected 6 octets", s)
	}
	for i, p := range parts {
		v, err := strconv.ParseUint(p, 10, 8)
		if err != nil {
			return a, fmt.Errorf("AMS NetID octet %q: %w", p, err)
		}
		a.NetID[i] = byte(v)
	}
	a.Port = port
	return a, nil
}
