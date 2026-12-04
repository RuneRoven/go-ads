// Package ads is a Beckhoff ADS client for TwinCAT 2 and TwinCAT 3 PLCs, in pure Go.
//
// It has two layers. [Client] is one TCP connection: each method is one ADS request, with no
// cache and no reconnect; after a drop every call returns [ErrTransportClosed] and the caller
// dials again. [Session] is for long-running consumers: it resolves symbols by name, keeps
// subscriptions alive across reconnects, online changes and runtime restarts, and reconnects
// with backoff. A Session does not expose the Client methods.
//
// # Connecting
//
// A Session needs the PLC's IP. The target AMS NetID and port are optional: when omitted they
// are asked from the device over UDP 48899 (the router's identify service), which needs no
// route and no credentials. The port is derived from the reported TwinCAT version (801 or
// 851); a project with several runtimes sets it explicitly.
//
//	ctx := context.Background()
//	sess, err := ads.NewSession(ctx, ads.AMSEndpoint{IP: "192.168.1.100"},
//		ads.WithRoute("my-route", "Administrator", "1"),
//		ads.WithLogger(slog.Default()),
//	)
//	if err != nil {
//		return err
//	}
//	if err := sess.Connect(ctx); err != nil {
//		return err
//	}
//	defer sess.Close()
//
// The PLC matches a route by the client's source NetID, not by its name. Credentials are only
// needed to create a route; with [WithRoute] the session first probes whether a route exists
// and registers one only if not. Without WithLocalAMS the source NetID is derived from the
// host IP. Route registration and NetID discovery use UDP 48899; reads, writes and
// notifications use TCP 48898 only. With UDP 48899 blocked, pass the AMS address and
// pre-register the route, or use [WithSkipRouteRegistration].
//
// A TwinCAT router accepts one TCP connection per source IP. A second Session, or another
// process, from the same host IP to the same PLC takes that connection over. Use distinct
// source IPs ([WithLocalBindIP], containers) or a local AMS router for several clients.
//
// Some devices (seen on TwinCAT 3.1.4026, TC/RTOS) answer over a connection they open back to
// the client on TCP 48898. The session then listens on that port; see [WithAmsPeerListen] and
// [WithoutAmsPeerFallback].
//
// A Connect error says which side failed: [ErrRouteNotServed] when the connection never
// carried a frame (route, NetID, credentials or AMS port), [ErrEstablishedDropped] when it
// was served and then dropped.
//
// # Reading and writing
//
// Symbols are resolved by name on first use, together with their datatypes; [Session.LoadSymbols]
// is only needed to list symbols. Values are strings:
//
//   - BOOL: "true" or "false"; integers and REAL/LREAL as decimal.
//   - STRING and WSTRING: the text up to the terminator; a write is cut to the declared length.
//   - TIME "HH:MM:SS[.fff]", TOD "HH:MM", DATE "YYYY-MM-DD", DT "YYYY-MM-DD HH:MM:SS".
//   - Enums: their number. Structs, function blocks and arrays: JSON, recursively.
//
// A write takes the same forms:
//
//	v, err := sess.ReadFromSymbol(ctx, "MAIN.nCounter")
//	err = sess.WriteToSymbol(ctx, "MAIN.stSetpoint", `{"rSpeed": 1.5, "bEnable": true}`)
//	vals, err := sess.ReadMultipleSymbols(ctx, []string{"MAIN.a", "MAIN.b", "GVL.c"})
//
// [Session.ReadMultipleSymbols] reads every name in one sum request. A write is sent once; a
// struct or array write fails when it leaves a member out or names one the type lacks. While
// the runtime is out of RUN, LoadSymbols fails with an error matching [ErrRuntimeNotRunning],
// and a subscription made then reports it per item and is added when RUN returns.
//
// # Subscribing
//
//	ch := make(chan *ads.Update, 256)
//	h, err := sess.AddSymbolNotification(ctx, "MAIN.nCounter",
//		100*time.Millisecond, 100*time.Millisecond, ads.TransModeServerCycle, ch)
//	for u := range ch {
//		if u.Stale != nil {
//			continue // see StaleInfo.Reason
//		}
//		fmt.Println(u.Variable, u.Value)
//	}
//
// [Session.AddSymbolNotifications] subscribes many at once, in chunks of up to 100. A
// subscription stays requested until [Session.DeleteDeviceNotification] or Close: it is
// added again after a reconnect, an online change or a runtime restart, and the handle the
// caller got keeps working. Samples arrive in order per handle. Update.Variable carries the
// name as the PLC's symbol table spells it (TwinCAT 2 upper-cases it).
//
// A cyclic heartbeat subscription detects subscriptions that stopped without any error, for
// example after a CONFIG to RUN toggle; see [WithNotificationHeartbeat] and
// [WithHeartbeatRecovery]. A full update channel drops the sample and logs once per 30 s.
//
// A PLC has limited capacity for notifications, and an overloaded PLC stops sending without
// an error. For hundreds of symbols polling with ReadMultipleSymbols is usually the safer
// choice; docs/PERFORMANCE.md in the repository has the measurements.
//
// # Online changes
//
// The session watches the PLC's online-change counter (TwinCAT 3, and TwinCAT 2 with
// TcSystem.lib). On a change, reads and writes wait while the symbols in use are compared
// with the PLC's; only the ones that changed are re-resolved and re-subscribed. A symbol
// version change (a full download) does the same. See [WithSymbolVersionStrategy].
//
// # Errors and logs
//
// Errors are [*Error] values with a [Code] and a [Category] that says who acts: transient,
// config, plc or bug. Match a code with errors.Is:
//
//	if errors.Is(err, ads.CodeSymbolNotFound) { ... }
//
// ERRORS.md in the repository lists every code with its meaning and a hint. The library logs
// nothing unless given a logger ([WithLogger], [WithClientLogger]). Every Info, Warn and Error
// record carries the attributes code and category, and ads_code when the PLC answered with a
// return code; match those, not the message text.
//
// # Health and events
//
// [Session.Health] reports the link, the runtime state, whether subscriptions deliver and
// the router's last memory reading, without asking the PLC. [Session.RouterStatus] reads the
// router's memory now. [WithOnEvent] delivers reconnects, lost and restored subscriptions,
// runtime state changes and reloads to one callback goroutine, in order. [WithTaskMonitor]
// warns when the PLC's CPU or tasks near their limits.
//
// # Process image
//
// [Client.ReadProcessInput] and the related methods access the I/O process image by offset,
// past the symbol table. A write to the output image can move actuators, and the PLC may
// overwrite it on its next cycle. Use symbol access unless the offsets are verified.
package ads
