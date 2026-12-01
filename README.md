# go-ads

A pure Go library for communicating with Beckhoff TwinCAT PLCs using the ADS (Automation Device Specification) protocol.

> **v2.4 behaviour change**: writing a struct or array with `WriteToSymbol` / `WriteMultipleSymbols` now fails when the value leaves a member out or names a key the type does not have. Before, the missing members were written as zero and unknown keys were ignored. Online changes now hold reads and writes for about a second while the symbols in use are checked; see [Online changes](#online-changes).
>
> **v2.2 breaking change**: every RPC method takes a `context.Context` as the first argument. `NewSession` accepts a typed `AMSEndpoint` plus options instead of 7 positional arguments. `Connect` takes `ctx` instead of a local-mode bool (use `WithLocalMode()`). `Symbol` is unexported (use `SymbolView`). `Update.Stale` is now `*StaleInfo`. See [CHANGELOG.md](CHANGELOG.md) for the full migration sketch.
>
> **v2.1 breaking change**: the previous `Connection` type has been renamed to `Session`, and the raw RPC surface has been split off into a separate `Client` type.

## Features

- **Connect with only an IP** — the target AmsNetId and AMS port are probed
  from the device when omitted (no route, no credentials needed for the probe).

- Connect to TwinCAT 2 and TwinCAT 3 PLCs over TCP
- Two-layer API: a Beckhoff-equivalent raw `Client` for one-shot consumers and a managed `Session` that adds caching, notification persistence, and auto-reconnect
- Read/write PLC symbols by name
- Batch read multiple symbols in a single round-trip (SumRead)
- Subscribe to symbol change notifications (single and batch)
- Automatic symbol table and datatype discovery
- Auto-reconnect with configurable backoff and notification re-subscribe
- Smart AMS route registration (probe-first, credential fallback)
- Stale handle detection across reconnects (epoch counter)
- Disconnect/reconnect event callbacks
- Symbol version change detection and refresh
- Online changes detected through the PLC's online-change counter (TwinCAT 3, and TwinCAT 2 with TcSystem.lib); only the symbols that changed are re-subscribed
- Whole structs and arrays decode without `LoadSymbols`: datatypes are fetched on demand
- Symbol lookups and handles in batches (SumReadWrite): 1200 unknown names resolve in 0.4 to 1.6 s instead of 6 to 25 s
- Subscribing stops before the PLC's AMS router runs out of memory
- Optional monitor that warns when the PLC's CPU or tasks are overloaded (`WithTaskMonitor`)

## Install

```bash
go get github.com/RuneRoven/go-ads/v2
```

## Quick start

```go
package main

import (
	"context"
	"fmt"
	"time"

	ads "github.com/RuneRoven/go-ads/v2"
)

func main() {
	ctx := context.Background()

	target, _ := ads.NewAMSAddress("5.1.2.3.1.1", 851)
	sess, _ := ads.NewSession(ctx, ads.AMSEndpoint{IP: "192.168.1.100", Port: 48898, AMS: target},
		ads.WithRoute("my-route", "Administrator", "1"),
		ads.WithRequestTimeout(5*time.Second),
	)
	if err := sess.Connect(ctx); err != nil {
		panic(err)
	}
	defer sess.Close()

	// Symbols are resolved on-demand — no full discovery needed.
	value, _ := sess.ReadFromSymbol(ctx, "MAIN.myVar")
	fmt.Println("Value:", value)

	// Optional: load the full symbol table, to list the symbols.
	sess.LoadSymbols(ctx)
	symbols, _ := sess.ListSymbols()
	fmt.Printf("Total symbols: %d\n", len(symbols))
}
```

## Target discovery — connecting without an AmsNetId

A wrong or absent NetID is the most common ADS misconfiguration, and the hardest
to recognise: the router accepts the TCP socket and then silently drops every
request, which looks nothing like an addressing mistake. So the address is
optional — omit `AMS` and the device is asked for it.

```go
// No AMS field at all: NetID and AMS port both come from the device.
sess, err := ads.NewSession(ctx, ads.AMSEndpoint{IP: "192.168.1.100"},
    ads.WithRoute("my-route", "Administrator", "1"),
)
```

The probe is the AMS router's identify service — UDP on the route-registration
port (48899), service id 1. It **registers nothing, needs no route and no
credentials**, and it answers before any route exists, which is what makes it
usable to bootstrap a connection rather than only to inspect one. Verified
against TwinCAT 2.10 (CX), TwinCAT 3.1.4024 (CX) and TwinCAT 3.1.4026 on TC/RTOS,
all three answering a request that carries a zero source NetID — so discovery
needs no local configuration either.

What you get, logged at Info so an operator learns the device's identity from one
line even when they supplied nothing:

```
INFO discovered target AMS address host=192.168.3.118 netID=5.66.133.203.1.1
     port=851 hostName=CX-4285CB twinCAT=3.1.4024
```

Cold bootstrap, measured end to end against a PLC with an empty route table and a
fresh boot (~1s):

```
discovered target AMS address netID=5.66.133.203.1.1 port=851 twinCAT=3.1.4024
route probe failed, registering route      <- no route yet, detected by trying
registering route localNetID=192.168.3.52.1.1 routeName=my-route
route registration successful
TCP reconnected after route registration
connected: symbol version 1
```

Two deliberate refusals:

- **The AMS port is inferred from the reported TwinCAT version, never guessed.**
  If a device reports no version, `NewSession` fails and tells you to set
  `AMS.Port` explicitly rather than planting 851 and addressing a runtime that may
  not exist. Multi-runtime projects (811, 852, …) must set it anyway — the
  inferred port is logged so that is visible.
- **The response is the identity of the router answering at that IP**, not "the
  NetID of the PLC behind it". On an embedded target (a CX, where router and
  runtime are the same device) those coincide. On an engineering PC or a gateway
  fronting other PLCs it is that machine's NetID and the PLC you want is an entry
  in its route table. Nothing in the response distinguishes the two, so nothing
  here pretends to.

Without credentials and without a route, `Connect` fails — and says why, in the
error itself rather than only in a log line:

```
transport dropped during connect to 192.168.3.118: ads: client transport closed
(a reset right after TCP connect means one of: no route is registered on the PLC
for our NetID (192.168.3.52.1.1), the target NetID (5.66.133.203.1.1) does not
exist on this PLC, the route credentials were rejected, or AMS port 851 addresses
no running runtime)
```

Use `WithTargetCheck` to verify a NetID you *did* supply against the device — see
[Connection options](#connection-options).

### Routes are matched by NetID, not by name

A route entry on the PLC authorises a **source AmsNetId** (and the IP it comes
from). The name is a PLC-side label, so it is needed only to *create* a route —
never to use one that already exists:

```go
// Already-provisioned device: no NetID, no route name, no credentials.
sess, err := ads.NewSession(ctx, ads.AMSEndpoint{IP: "192.168.1.100"})
```

Consequences worth knowing, all measured on TwinCAT 2.10 and TwinCAT 3.1.4024:

- **Passing a different route name does not create a second entry.** With a route
  already present for your NetID the probe succeeds and registration is skipped —
  logged as `route already exists on PLC, skipping registration`. Duplicate entries
  are one of the ways these devices go mute, so this matters more than it looks.
- **What must line up is your source NetID.** Without `WithLocalAMS` the library
  derives it from the host IP, so a pre-registered route has to have been created
  for *that* NetID. If it was not, the PLC resets the connection and the error names
  it: `no route is registered on the PLC for our NetID (…)`.
- **A single failed probe is not taken as proof a route is missing** — it is retried
  once before falling back to registration, because the first transport attempt
  after a PLC boot is unreliable (observed on TC2).

Cold bootstrap timings against an empty route table, for reference: ~1.0s on
TwinCAT 3.1.4024, ~1.2s on TwinCAT 2.10 (including the retry above).

### If UDP 48899 is blocked

The identify service and route registration share that port, so a firewall in front
of it removes both — while ordinary ADS traffic, which is TCP 48898 only, keeps
working. Measured behaviour:

| capability | UDP 48899 blocked |
|---|---|
| NetID / port discovery | unavailable — pass `AMS` explicitly |
| route registration | unavailable — pre-register the route on the PLC, or pass `WithSkipRouteRegistration()` |
| `WithTargetCheck` verification | skipped, never fatal (see below) |
| reads, writes, notifications | unaffected |

Discovery fails fast rather than handing back a session that would silently drop
every request — three attempts inside a 3s budget, then `NewSession` returns:

```
ads: NewSession: target AMS address incomplete and discovery failed (set remote.AMS
explicitly if the device does not answer the identify service): identify 192.0.2.1:
no answer after 3 attempts: ... i/o timeout
```

Verification is different on purpose: **an unanswered probe is never a failure, in
any `TargetCheck` mode.** A Windows TwinCAT host was observed serving ADS on TCP
with UDP 48899 firewalled off, and refusing those sessions over a check that could
not run would trade a real capability for a diagnostic. Only a definite mismatch is
reported. The skip is logged at Info, so silence never reads as "verified".

## Two layers

The library exposes two types. Pick the one that fits your consumer.

### Client — raw RPC (Beckhoff-equivalent)

`Client` is a thin wrapper around one TCP connection. Each method is a single ADS round-trip. No symbol cache, no notification persistence, no auto-reconnect. If the transport drops, every subsequent call returns `ErrTransportClosed` and the caller reconstructs a new `Client`.

Use this for one-shot consumers — CLI tools, web ADS browsers doing a quick probe, scripts that send a single command and exit.

```go
ctx := context.Background()

client, err := ads.Dial(
    "192.168.1.100", 48898,
    ads.AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851},
    ads.AMSAddress{NetID: [6]byte{192, 168, 1, 50, 1, 1}, Port: 30000},
    5*time.Second,
    ads.WithClientLogger(slog.Default()),
)
if err != nil {
    panic(err)
}
defer client.Close()

info, _ := client.ReadDeviceInfo(ctx)
fmt.Printf("Device: %s\n", string(info.DeviceName[:]))

handle, _ := client.GetHandleByName(ctx, "MAIN.myVar")
defer client.ReleaseHandle(ctx, handle)

data, _ := client.Read(ctx, uint32(ads.GroupSymbolValueByHandle), handle, 4)
fmt.Printf("Value bytes: %v\n", data)
```

### Session — managed (long-running consumers)

`Session` wraps a `Client` and adds the value-add for long-running consumers: symbol cache, name-based read/write, notification persistence with auto-resubscribe, auto-reconnect with backoff, online-change handling, lifecycle callbacks. `Session` does NOT promote Client methods — call `sess.ReadFromSymbol(name)` for cache-aware access; raw consumers construct a separate `*Client`.

Use this for daemons, message brokers, or anything that should survive a network blip without manual intervention.

```go
ctx := context.Background()
target, _ := ads.NewAMSAddress("5.1.2.3.1.1", 851)
sess, _ := ads.NewSession(ctx, ads.AMSEndpoint{IP: "192.168.1.100", Port: 48898, AMS: target},
    ads.WithRoute("my-route", "Administrator", "1"),
    ads.WithAutoReconnect(true),
    ads.WithOnReconnect(func() { log.Println("back online") }),
)
sess.Connect(ctx)
defer sess.Close()

// Cache-aware read (resolves on-demand, then caches for the connection's lifetime).
value, _ := sess.ReadFromSymbol(ctx, "MAIN.myVar")

// Persistent subscription (resubscribes automatically after a reconnect).
ch := make(chan *ads.Update, 64)
sess.AddSymbolNotification(ctx, "MAIN.bCounter", 100*time.Millisecond, 100*time.Millisecond,
    ads.TransModeServerOnChange, ch)
for update := range ch {
    if update.Stale != nil {
        fmt.Println("STALE:", update.Stale.Reason, update.Variable, update.Value)
        continue
    }
    fmt.Println(update.Variable, update.Value)
}
```

## Example CLI

A ready-to-run example is included with two demo modes (Session-managed and
raw Client). Selection is interactive by default, or via `ADS_DEMO`:

```bash
cd examples/cli
ADS_PLC_IP=192.168.1.100 ADS_TARGET_AMS=5.1.2.3.1.1 \
ADS_SYMBOL_NAME=MAIN.bCounter ADS_DEMO=session go run .
```

See `examples/cli/README.md` for the full env-var reference.

## Connection options

All options are passed to `NewSession` and have sensible defaults:

```go
target, _ := ads.NewAMSAddress(netid, 851)
sess, _ := ads.NewSession(ctx, ads.AMSEndpoint{IP: ip, Port: 48898, AMS: target},
    // Route registration — probe first, register with credentials only if needed
    ads.WithRoute("my-route", "Administrator", "1"),

    // Logger (default: nothing is logged)
    ads.WithLogger(myLogger),

    // Reconnect backoff strategy (default: 1s×3, 5s×3, 15s×4, then 30s cap)
    ads.WithBackoff(ads.BackoffConfig{
        InitialInterval: 1 * time.Second,
        InitialAttempts: 3,
        MidInterval:     5 * time.Second,
        MidAttempts:     3,
        SlowInterval:    15 * time.Second,
        SlowAttempts:    4,
        MaxInterval:     30 * time.Second,
    }),

    // Disable auto-reconnect (caller must call sess.Reconnect() manually)
    ads.WithAutoReconnect(false),

    // Event callbacks (run in goroutine, must not block)
    ads.WithOnDisconnect(func() { log.Println("disconnected") }),
    ads.WithOnReconnect(func() { log.Println("reconnected") }),

    // Fail reconnect if previously-resolved symbols are missing (e.g., after PLC online change)
    // maxAttempts=3 means retry 3 times before closing the connection
    ads.WithStrictReconnect(3),

    // Always register route with credentials (skip probe, for non-persistent route environments)
    ads.WithForceRouteRegistration(),

    // Override callback IP for Docker/VPN/NAT (default: derived from AMS NetID)
    ads.WithHostIP("192.168.1.50"),
)
```

| Option | Default | Description |
|--------|---------|-------------|
| `WithRoute(name, user, pass)` | No route | Register AMS route via UDP. Probes first, registers only if needed |
| `WithBackoff(cfg)` | 1s×3, 5s×3, 15s×4, 30s cap | Stepped reconnect backoff with configurable tiers |
| `WithAutoReconnect(bool)` | `true` | Auto-reconnect on TCP errors. When `false`, sets disconnected flag only — caller must call `Reconnect()` |
| `WithOnDisconnect(fn)` | None | Callback on disconnect detection |
| `WithOnReconnect(fn)` | None | Callback after a successful reconnect, and after an automatic symbol reload (both re-resolve the symbols and re-subscribe) |
| `WithStrictReconnect(n)` | Graceful skip (missing symbols warned + removed) | Fail if on-demand symbols missing after reconnect. `n` = max retry attempts before closing |
| `WithForceRouteRegistration()` | Probe first | Always register route with credentials (skip probe). Requires `WithRoute` |
| `WithHostIP(ip)` | Derived from AMS NetID | IP the PLC uses to reach this client (Docker/VPN/NAT). Requires `WithRoute` |
| `WithLogger(logger)` | none: nothing is logged | Structured logger. Warn and Error records carry `code` and `category` (see ERRORS.md) |
| `WithSymbolVersionStrategy(s)` | `SymbolVersionAutoReload` | Online-change handling strategy (`AutoReload` / `Close` / `Ignore`) |
| `WithMaxSymbolVersionReloadAttempts(n)` | `3` | Cap reload attempts within the sliding window (AutoReload only) |
| `WithSymbolVersionReloadWindow(d)` | `60s` | Sliding window length for the reload-attempt cap |
| `WithOnSymbolVersionChanged(fn)` | None | Callback fired once per stale-cache detection (`reason` is one of the `Reason*` constants), once per online change the PLC reports (`ReasonOnlineChange`), and with `ReasonHeartbeatSilent` under `WithHeartbeatRecovery(HeartbeatRecoveryObserve)` |
| `WithLocalAMS(addr)` | NetID auto-derived; Port random in 32768-49151 | Override source AMSAddress in outgoing ADS headers. The AMS port is a logical identifier inside the header, NOT the TCP source port (kernel-assigned) and NOT the TCP destination port (always 48898). Each Session randomizes by default so distinct Session instances present distinct AMS source identities to the PLC |
| `WithLocalBindIP(ip)` | Unset — OS picks via routing table | Pin the outbound TCP source IP. Used for multi-Session deployments on hosts with IP aliases. Invalid IP → Warn + nil (OS routing). See §Limitations for the multi-Session constraint |
| `WithSkipRouteRegistration()` | Off | Explicit opt-out from probe+AddRoute. Required when routes are managed externally (TC3 UI pre-registered, AmsRouterDaemon front-end). Equivalent to omitting `WithRoute` but explicit |
| `WithLocalMode()` | Off | Target the in-process TwinCAT runtime at 127.0.0.1 |
| `WithRequestTimeout(d)` | 5s | Per-request timeout for ADS commands and initial TCP dial |
| `WithNotificationHeartbeat(interval, missed)` | `2s`, `5` | Tune the internal cyclic subscription that detects subscriptions dying silently. `interval` is clamped to the ADS cycle-time limit (~400s); `missed` below 2 is raised to 2 |
| `WithoutNotificationHeartbeat()` | Heartbeat on | Opt out. Saves one PLC notification handle and one 1-byte sample per interval, at the cost of not noticing a runtime restart that leaves the TCP connection up |
| `WithNotificationSilenceTimeout(d)` | Derived from `missed` (10s) | State the tolerated silence as a duration instead of a tick count; `missed` is derived (rounded up, floored at 2). Last of this and `WithNotificationHeartbeat`'s `missed` wins |
| `WithHeartbeatRecovery(mode)` | `HeartbeatRecoveryImmediate` | What happens when the heartbeat goes silent. `Immediate` re-subscribes at once; `Confirm` waits for a second consecutive silent window before churning every handle; `Observe` reports (log + `ReasonHeartbeatSilent` callback) and leaves the rebuild to the consumer |
| `WithRuntimeStateWatch(d)` | `5s` | How often the runtime state (RUN/CONFIG) is polled on the system service port. **Was previously the heartbeat interval** — the two are independent as of this release |
| `WithoutRuntimeStateWatch()` | Watch on | Turn the state poll off. The gates on symbol and subscription calls then fall back to permitting, so a PLC in CONFIG fails the older, more obscure way |
| `WithAmsPeerListen(port)` | Off (fallback binds 48898 on demand) | Listen on `port` for a connection the PLC opens to US. Needed for devices that treat their route to this host as a peer route and answer only on their own connection |
| `WithoutAmsPeerFallback()` | Fallback on | Never bind the AMS port. Use on hosts where a local TwinCAT router owns 48898 |
| `WithTaskMonitor(d)` | Off | Every `d` (at least 10 s) while connected, read the PLC's real-time CPU load and task counters and log a Warn when the CPU reaches 90 % of its limit, a task overran its cycle, or a task used more than 80 % of its cycle. `d` of 0 or less is off. Works without the heartbeat |

### Combining options

All options are composable — no mutual exclusions. Some require others to have effect:

| Option | Requires | Notes |
|--------|----------|-------|
| `WithForceRouteRegistration()` | `WithRoute()` | No-op without route credentials |
| `WithHostIP()` | `WithRoute()` | Only affects route registration packet |
| `WithBackoff()` | — | Used in both auto and manual `Reconnect()` |
| `WithStrictReconnect()` | — | Only affects on-demand symbols (resolved via `GetSymbol` before reconnect) |
| `WithOnDisconnect()` / `WithOnReconnect()` | — | Fire regardless of auto/manual reconnect mode |
| `WithAutoReconnect(false)` | — | Backoff still applies when caller invokes `Reconnect()` manually |
| `WithSkipRouteRegistration()` | — | Overrides `WithRoute`. Skip wins. Useful when an options chain is built uniformly across Sessions and only some opt out |
| `WithLocalBindIP(ip)` | Host must have `ip` aliased on a local interface before `Connect` | OS returns "address not available" from Dial if alias missing |
| `WithAmsPeerListen(port)` | — | Also sets the port the automatic fallback uses. Mutually pointless with `WithoutAmsPeerFallback()` (the listener would never be used) |
| `WithNotificationHeartbeat()` | At least one subscription | The heartbeat is established alongside the first subscription and released with the last |

## Runtime state: CONFIG vs RUN

A TwinCAT system in configuration mode has no runtime port. Every request to it
comes back with AMS error `0x06` (target port not found) — measured on TC3.1.4024 —
while the **system service** on port 10000 stays up and answers `ADSState=15`
(CONFIG). So the state can be asked for, just not of the runtime.

The session polls it (at the heartbeat interval, one small request over the
connection it already has) and behaves accordingly:

| | Behaviour |
|---|---|
| `Connect` | **Succeeds.** The session is usable and waits; there is simply no runtime to talk to yet |
| `LoadSymbols` | **Refuses**, with an error wrapping `ErrRuntimeNotRunning` that names the ADS state |
| `AddSymbolNotification(s)` | **Accepts and waits**: each item reports `ErrRuntimeNotRunning` with the ADS state, stays requested, and is added when RUN returns |
| `IsClosed()` | Stays `false` — nothing is wrong |
| Back in RUN | The poll notices and the same calls start working, with no reconnect and no rebuild |

```go
if _, err := sess.AddSymbolNotification(ctx, "MAIN.x", 0, 0, ads.TransModeServerOnChange, ch); errors.Is(err, ads.ErrRuntimeNotRunning) {
    // Not a failure: the PLC is in CONFIG. The subscription stays requested
    // and starts delivering when the runtime returns to RUN.
    log.Printf("PLC not running: %v", err)
}
```

Note the transition is usually CONFIG → STOP → RUN with a few seconds between, so
gate on "is it RUN", not "is it CONFIG": the runtime port exists during STOP but is
not executing.

The gate only ever fires on a positive reading. A device that does not serve the
system service port behaves exactly as before, and the poll gives up after five
consecutive failures.

## Online changes

An online change keeps the connection up and, measured on TwinCAT 2 and 3, never moves the symbol version. A variable can change type or move in memory; its handle follows it, but a value decoded with the old type is wrong without any error. For example, a DINT that became an INT still answers with four bytes, two of them left over.

The session watches the PLC's online-change counter from the moment it connects, also when it only polls:

| PLC | Counter |
|---|---|
| TwinCAT 3 | `TwinCAT_SystemInfoVarList._AppInfo.OnlineChangeCnt` |
| TwinCAT 2 | `.SYSTEMINFO.ONLINECHANGECOUNT`, present when the project uses TcSystem.lib |

When the counter moves:

1. `WithOnSymbolVersionChanged` fires with `ReasonOnlineChange`.
2. Until the check below is done, every notification sample carries `Update.Stale` with `ReasonOnlineChange`, and `ReadFromSymbol`, `ReadMultipleSymbols`, `WriteToSymbol` and `WriteMultipleSymbols` wait.
3. The symbols in use (subscribed, or read before) are compared with what the PLC has now: type, size, address and the type definitions. Only the ones that differ are dropped from the cache and re-subscribed; the others keep running.
4. The check runs a second time one second later, because TwinCAT 2 moves the counter before it rewrites its symbol table.

The wait lasts about one second on each online change. Every `ReadMultipleSymbols` also carries the counter and the symbol version as two extra items, so a poll never returns values read before an online change was noticed, nor, under the default `SymbolVersionAutoReload`, before a full download was. On the lab PLCs this costs under half a millisecond per poll.

A symbol version change (a full download, and on TwinCAT 2 a runtime restart) runs the same comparison under the default `SymbolVersionAutoReload`. Every symbol handle is dropped at once and taken again on next use. Only subscriptions whose symbol changed are re-subscribed; the others keep delivering. A session that resolves symbols on demand uploads no symbol table for this. If the PLC is not in RUN, the check waits for RUN. A check the PLC does not answer is tried again after 1, 2 and 4 seconds. After that, all symbols are reloaded the way the session first loaded them, and everything is re-subscribed.

A PLC without either counter (TwinCAT 2 without TcSystem.lib) gets one Warn per session, and the symbols in use are checked every minute instead. Between two checks, a type change can deliver wrong values. Load such changes with a full download, or add TcSystem.lib to the project.

## Diagnosing a dropped connection

A TCP drop has two very different meanings, and they used to look identical — both surfaced as
`ErrTransportClosed` with a hint naming the route. The session now classifies them by whether the
connection ever carried an AMS frame, and reports the verdict in the log for every drop, and as a
sentinel on the error `Connect` returns:

| Verdict | Sentinel | What it means | Where to look |
|---|---|---|---|
| Never served | `ErrRouteNotServed` | The connection was dropped without carrying a single frame | Route for our NetID, target NetID, credentials, AMS port, or another client on this host IP holding the router's single per-host TCP slot |
| Established drop | `ErrEstablishedDropped` | The connection had been delivering frames and was then dropped | Not the route — it was demonstrably being served. Eviction by another client on this IP, a runtime restart, or the network path |

```go
if err := sess.Connect(ctx); err != nil {
    switch {
    case errors.Is(err, ads.ErrEstablishedDropped):
        // the route worked a frame ago; do not go hunting route tables
    case errors.Is(err, ads.ErrRouteNotServed):
        // addressing or route problem
    }
}
```

**Scope of the sentinels:** they are attached to the error `Connect` returns when the transport
drops during a connect. A drop on an already-running session is handled by the reconnect
machinery and does not surface an error to the caller — RPCs issued in that window still fail
with `ErrTransportClosed`, and the verdict for that drop is in the log line below.

Both log lines carry `localPort`, `framesPrimary`, `framesPeer` and `uptime` at INFO, so a drop
can be correlated against a packet capture after the fact. Note `framesPeer`: on a device that
answers only on the connection it opens to us (see §Peer-route devices), the primary socket
carries no frames at all, so the verdict counts frames on either socket.

A connection that keeps dropping is throttled across reconnect cycles, not just within one:
anything that fails to stay up for 60s counts as a flap and escalates through the
`WithBackoff` tiers, up to `MaxInterval` (30s by default). Lower `MaxInterval` if stream
continuity during a flapping episode matters more than sparing the PLC's socket table.

## Peer-route devices

Some devices treat their route to this host as a *peer* route: they accept our TCP
connection, process our requests, and then send every response over a connection
**they** open to us on 48898. Measured on TC3.1.4026 (TC/RTOS); TC2 2.10 and
TC3.1.4024 answer on our connection instead. A client that cannot accept the
inbound connection sees every request time out, and Beckhoff's own Linux AdsLib
never listens, so it cannot talk to such a device at all.

Nothing needs configuring: when a Connect proves the device is otherwise silent,
the session binds the AMS port, discovers the device is answering there, and
carries on — announced at `WARN`, because a device in this state is worth an
operator's attention. `WithAmsPeerListen(port)` picks a different port;
`WithoutAmsPeerFallback()` refuses to bind at all, for hosts where a local TwinCAT
router owns 48898.

The fact is remembered per process, keyed by host and port: learning it costs a
probe timeout plus the route-activation budget (~18s), and every later session to
the same device skips straight to listening (~1s) and registers no route it does
not need.

## Notifications and backpressure

### Subscriptions that die silently

Restarting a TwinCAT runtime, or toggling CONFIG and back, kills every notification
a client holds **without anything observable happening**: measured on TC3.1.4024
across CONFIG → RUN with no program change, three runs including a fully passive
listener, the TCP connection survives, the symbol version is unchanged, ADS state
reads back identical, no error and no terminal sample arrives — and the
subscriptions never deliver again. 210 samples, then silence.

Silence alone proves nothing either, because an on-change subscription on a
constant symbol is legitimately silent forever. So the session keeps one internal
CYCLIC subscription on the symbol-version group: TwinCAT pushes those on a timer
regardless of change, which makes *its* silence conclusive. On that same transition
the beat and the caller's samples stop in the same second.

Missing five intervals (default 2s each) means the subscriptions are treated as
dead and re-established from the stored configs — no polling, no caller
involvement, and the PLC does the sending. Cost: one notification handle and one
byte per interval. Silence is counted in ticks of a monotonic ticker, so a
wall-clock step (an RTC-less box syncing NTP, a resumed VM) cannot fake it.

Recovery backs off as it fails, and while the runtime is known to be out of RUN
it waits without attempting anything; the subscriptions stay requested
throughout. A re-subscribe the PLC accepts but drops again within two
windows counts as failed too. See
[Notification limits and failure modes](#notification-limits-and-failure-modes)
for what else is detected and what is not.

A TwinCAT CE 2.10 PLC drops every subscription of a client when it cannot send to
it for a moment, for example during a short Wi-Fi drop: with 200 subscriptions at
100 ms a 2 s stall is enough. The connection stays up and reads keep working, but
no notification arrives again until the subscriptions are added anew. The PLC
answers the deletes of the old handles with `0x715` (client not registered), and
the session then re-adds every subscription, and logs that the PLC dropped the
client. The gap is the heartbeat's detection time plus about a
second. A TwinCAT 2.11 PLC and TwinCAT 3 PLCs held a 10 s stall and sent the
backlog afterwards. Use a wired link to such a PLC, or poll, if the gap matters.
See [PROTOCOL.md](docs/PROTOCOL.md#send-stall-on-twincat-ce-210).

Notification delivery is **non-blocking**: if the receiver's channel is full, the notification is dropped and a warning is logged. This prevents goroutine accumulation and ensures the receive pipeline is never stalled by a slow consumer.

**Sizing your channel buffer:**

```go
// Small buffer — fine for low-frequency or on-change notifications
ch := make(chan *ads.Update, 64)

// Large buffer — recommended for high-frequency cyclic notifications
// (e.g. 100 symbols × 10ms cycle = 10,000 notifications/sec)
ch := make(chan *ads.Update, 4096)
```

If you see `"notification dropped (channel full)"` warnings, either:
1. Increase the channel buffer size
2. Consume notifications faster (dedicated drain goroutine)
3. Reduce the notification cycle time on the PLC side

### Handle hygiene across reconnects and crashes

The library actively prevents PLC notification-handle accumulation
(Beckhoff/ADS #268) via three complementary strategies:

1. **Orphan-Delete.** When a notification arrives for a handle the
   Session no longer tracks (typically leaked by a prior process
   crash), the library asynchronously issues a best-effort Delete RPC
   for that handle. Throttled, sem-bounded, race-aware.
2. **Auto-reload pre-delete.** On `SymbolVersionAutoReload`, a changed
   symbol's subscription is deleted PLC-side before it is re-subscribed.
   When the check falls back to a full reload, every current handle is
   deleted first. Prevents handle retention across online-change
   boundaries.
3. **Reconnect pre-delete.** On TCP reconnect, the library snapshots
   pre-reconnect handles, deletes them on the new transport, then
   re-subscribes with fresh handles. `0x715 DeviceClientUnknown` (PLC
   dropped client identity) is treated as cleanup-success.

No user action needed; the strategies fire automatically. Documented
in detail in [IMPLEMENTATION.md → Notification handle hygiene](docs/IMPLEMENTATION.md#notification-handle-hygiene).

Symbol handles, which reads, writes and subscriptions use, go back to the PLC in sum writes of
up to 256 when a session closes or the symbol table is replaced. A TwinCAT 2.10 system refuses
handle releases inside a sum command, so there they go one by one. Beckhoff requires TwinCAT 2.11
build 1550 for releasing handles in a sum command.

A PLC hands out handles from a pool that grows on demand. After a restart, the pool holds about
2000 handles on TwinCAT 3 and 8343 on TwinCAT 2. A batch that runs past it is partly refused while
the pool grows: 0x716, or 0x710 "symbol not found" on a CX7000. The library asks for the refused
names again in one batch. The PLC logs each refusal in its event log ("AdsParseSymbol no more
handles!"), once per growth step until the next restart. Beckhoff recommends at most 550
notifications per device, far below the pool.

## Limitations

### One Session per source IP per target PLC

TwinCAT PLCs enforce a **single active TCP connection per source IP** on their ADS server (TCP/48898). This is a server-side constraint outside the library's control. Documented in [Beckhoff/ADS#49](https://github.com/Beckhoff/ADS/issues/49), [Beckhoff/ADS#72](https://github.com/Beckhoff/ADS/issues/72), [jisotalo/ads-client#47](https://github.com/jisotalo/ads-client/issues/47).

What this means concretely:

- ✅ **One process, one Session to one PLC** — supported, the normal case.
- ✅ **One process, multiple Sessions to *different* PLCs** — supported (each PLC sees one client).
- ❌ **Multiple Sessions to the *same* PLC from the same host IP** — second Session's TCP gets reset; if it sends `AddRoute` UDP, the first Session's existing TCP also gets closed by the PLC. This holds regardless of distinct AMS NetIDs, distinct AMS ports, distinct route names, or whether routes are pre-registered.
- ❌ **Multiple processes on the same host, each opening a Session to the same PLC** — same constraint; whichever process connects last wins.

Workarounds for multi-process / multi-Session-same-PLC:

1. **Distinct source IPs.** Deploy each process behind its own network namespace / container with bridge networking, so each has a unique IP from the PLC's perspective.
2. **`WithLocalBindIP(ip)`** if the host has multiple NICs or IP aliases — pin each Session to a distinct local IP. Requires admin-configured network setup.
3. **Local AMS router daemon** (Beckhoff's recommended pattern) — run [`Beckhoff.TwinCAT.Ads.TcpRouter`](https://www.nuget.org/packages/Beckhoff.TwinCAT.Ads.TcpRouter) or the open-source [AmsRouterDaemon](https://github.com/Beckhoff/ADS) on the host; client processes connect to `127.0.0.1:48898` and the daemon multiplexes a single connection to the PLC. The library does not bundle a router — it is a separate sidecar.

### Notification limits and failure modes

#### Beckhoff's limits

| Limit | Beckhoff source |
|---|---|
| At most 550 notifications per device recommended; "otherwise increase the payload by working with structures or use sum commands" | [ADS protocol](https://infosys.beckhoff.com/content/1033/tc3_grundlagen/115880971.html) |
| 550 notifications per ADS port (TcAdsDll) | [AdsSyncAddDeviceNotificationReq](https://infosys.beckhoff.com/content/1033/tc3_adsdll2/117525899.html) |
| 1024 server-side notification registrations, system-wide | [AdsTransMode](https://infosys.beckhoff.com/content/1033/tcadsnetref/7313078411.html) |
| At most 500 sub-commands per sum command; the PLC works through a whole sum request before starting its next cycle | [ADS system services](https://infosys.beckhoff.com/content/1033/tc3_grundlagen/117463563.html), [ISumCommand](https://infosys.beckhoff.com/content/1033/tc3_adsnetref/7313686667.html) |

The library enforces none of these counts; it does guard the router's memory, see [Router memory](#router-memory). It subscribes large batches in chunks of up to 100, which keeps each sum request well under 500 and short for the PLC cycle; reads and writes go out as requested, so a `ReadMultipleSymbols` with more than 500 names is one sum request above Beckhoff's limit. The notification heartbeat takes one registration of its own. Past the registration limit a PLC may answer `0x716 NoMoreHandles`, but a TwinCAT 2 runtime has also been seen to stop with a page fault instead.

#### Router memory

Every notification takes memory in the PLC's AMS router, and a full router gives no error first: on TwinCAT 2 with a 2 MB router, around 1,700 on-change notifications stopped the whole runtime, and only a power cycle brought it back.

Before each subscribe chunk the session reads the router's free memory and estimates what the chunk takes. It sends only what leaves a reserve free, a tenth of the router but at least 128 KB. The rest comes back per item with `CodeRouterMemoryLow` in `Skipped`, and an Error says why. Below a quarter free it logs a Warn.

The estimate per notification is the most the four lab PLCs used:

| | Cyclic | On-change |
|---|---|---|
| TwinCAT 2 | 220 bytes + 2 × size | 1,200 bytes + 2 × size |
| TwinCAT 3 | 200 bytes + 2 × size | 240 bytes + 2 × size |

Large symbols took up to twice their size: an 18 KB array cost 37 KB on-change. On TwinCAT 3 a MaxDelay longer than the CycleTime holds samples in the router. The estimate adds 2 × samples × (8 + size), but at most three times the size or 8 KB, whichever is larger. With a 10 ms cycle and a 1 s MaxDelay, a 40-byte struct took 7.9 KB. TwinCAT 2 showed no such increase. [Beckhoff's sizing rule](https://infosys.beckhoff.com/content/1033/tcadscommon/12439668747.html) counts every buffered sample and rounds up to 1 KB per notification. The lab PLCs held far fewer samples for large symbols, so the estimate follows the measurements.

Measured on the same TwinCAT 2 PLC: the guard stopped at 1,571 on-change notifications with 224 KB free, and the PLC kept running.

Other clients on the PLC, an HMI for example, use the same router. A router that cannot be read does not block subscribing.

#### Which task delivers

On TwinCAT 3, ServerCycle and ServerOnChange are checked in the PLC's first task, `TwinCAT_SystemInfoVarList._TaskInfo[1]`:

- Its cycle is the fastest delivery. For 1 ms, the 1 ms task must be the first task: give it the highest priority, then rebuild and download the PLC project. The order is fixed at build time; check `_TaskInfo[1].TaskName`.
- If that task is disabled, no notification arrives at all, although subscribing succeeds.

ServerCycle2 and ServerOnChange2 are checked in the task that owns the variable and ignore the CycleTime: a 1 ms task delivers every 1 ms even when 100 ms was requested. Beckhoff advises against them "in the default case". Details in [PROTOCOL.md, Transmission Modes](docs/PROTOCOL.md#transmission-modes).

Global variables report no owning task. For them, the CycleTime of an in-context mode picks the task whose cycle is exactly that CycleTime. The library logs the chosen task at Info, once per task and connection. When no task has that cycle, or the CycleTime is 0, the subscription uses the standard mode with the requested CycleTime. The library logs a warning whose `taskCycles` lists the cycle times that would select a task. TwinCAT 2 reports no task contexts, so it always uses the standard modes.

This matters when the first task is fast. The standard modes are checked in the first task. On a CX8190 with a 1 ms first task, 1000 on-change subscriptions at 100 ms stopped within seconds. The same 1000 with ServerOnChange2 and a CycleTime of 10 ms ran in the 10 ms task. They delivered 100,000 samples/s for 5 minutes. With in-context modes, each variable can deliver once per cycle of that task, so a value that changes every cycle sends ten times what a 100 ms CycleTime would.

#### PLC capacity

The PLC pays per notification more than per byte: one 22 KB struct array as a single notification ran at 10 ms where 550 separate struct notifications carrying the same 22 KB did not. Subscribe to a struct or array rather than to each of its members.

There is a limit on the other side too. One of the TwinCAT 2 CX controllers could not send one 18 KB array every 100 ms next to 550 counter subscriptions: within 10 s it dropped every subscription of the connection, each time it was re-subscribed. The same 550 counters with 200 separate struct elements ran clean at 7,500 samples per second. On a small TwinCAT 2 controller, subscribe to large arrays in slices, or give them a longer cycle time.

Measured in the lab, ServerCycle on counters, runs of 2 to 3 minutes:

| PLC | Clean | Not clean |
|---|---|---|
| CX8190 (TwinCAT 3) | 1000 tags at 10 ms; 100 tags at 1 ms with the 1 ms task first | 550 tags at 1 ms |
| CX1020 (TwinCAT 2.11) | 1000 tags at 10 ms; 100 tags at 1 ms | 250 tags at 1 ms |
| TwinCAT 2.10 | 1000 tags at 10 ms | 10 tags at 1 ms stall now and then |
| CX7000 (TwinCAT 3) | 1000 tags at 100 ms; 100 tags at 10 ms | 1 ms at any size |

A PLC over its capacity does not refuse the subscription. It delivers late, drops single subscriptions, or stops delivering while the connection stays up. A CX7000 asked for 1 ms filled its AMS router (`0x0004 mailbox full`) and answered no ADS request at all until it was power-cycled.

#### Polling or notifications for hundreds of symbols

Polling with `ReadMultipleSymbols` is the most reliable way to read several hundred symbols. It reads every name in one sum request, so the cost is one round trip per poll whatever the symbol count. It has no subscription the PLC can drop.

Measured on four PLCs (TwinCAT 2.10, TwinCAT 2.11, CX8190 and CX7000 with TwinCAT 3), counters rising every 1 ms, runs of 30 minutes:

| Symbols | Read | Result |
|---|---|---|
| 550 and 751 (with structs) | `ReadMultipleSymbols` in a loop | Clean on all four, apart from one 2.5 s gap on the CX7000. One read of 550 took 4 to 8 ms, 16 ms on the CX7000 (cable). 1000 symbols every 100 ms ran 3.5 hours clean on all four. |
| 550 | ServerCycle, 100 ms | Clean on three. TwinCAT 2.10 stopped sending everything a few times per hour over Wi-Fi: it drops the client when a link stall holds up its sending (see [Subscriptions that die silently](#subscriptions-that-die-silently)). The heartbeat noticed after 10 s and the re-subscribe brought it back. On cable it ran 15 minutes without a stop. |
| 751 (with structs) | ServerCycle, 100 ms | Clean on three; the CX7000 is past its capacity. |
| 751 (with structs) | ServerOnChange, 100 ms | TwinCAT 2.10, 2.11 and the CX7000 reached a state where they accepted every subscription and sent nothing. Neither waiting nor re-subscribing ended it. |

One `ReadMultipleSymbols` of many symbols, back to back over Wi-Fi (polls on cable are faster). No errors; PLC CPU rose by at most a few points:

| Symbols | CX8190 | CX7000 | TwinCAT 2.11 | TwinCAT 2.10 |
|---|---|---|---|---|
| 1000 | 16 ms | 34 ms | 12 ms | 17 ms |
| 2500 | 29 ms | 84 ms | 16 ms | 36 ms |
| 5000 | 47 ms | 166 ms | 24 ms | 74 ms |

The same sum read without decoding the values took 0-20 % less, so the time is the PLC's and the link's. A read per symbol (`ReadFromSymbol` in a loop) costs one round trip each, 6-10 ms over Wi-Fi: 100 symbols take about a second.

For many symbols:

- Poll, at 100 ms or slower, or every 500 ms or slower on a small CPU such as the CX7000.
- Subscribe to a struct or array instead of its members; that helps polling too.
- Keep notifications under 550 per PLC, counting every client and the heartbeat.
- Prefer ServerCycle to ServerOnChange for large subscription sets.
- On TwinCAT 2.10, use a CycleTime of 500 ms or more.

#### What the library detects

| Situation | Detected by | Action |
|---|---|---|
| Runtime restart or CONFIG toggle (all notifications stop, nothing else changes) | heartbeat silence | re-subscribe everything from the stored configs |
| A cyclic subscription (ServerCycle, ServerCycle2) stops while the heartbeat continues | its silence for more than ten cycles and the recovery window | re-subscribe only that subscription |
| Connection drop or network outage | transport error or heartbeat silence | reconnect, then re-subscribe |
| A re-subscribe is refused, or the PLC loses the subscriptions again soon after | recovery counts as successful only after two healthy windows | the silence is then checked with the heartbeat alone, one Add per check; everything is re-subscribed once beats flow again. Re-subscribes that hold only briefly back off from 10 s, doubling to 30 s, or to 5 min on a PLC without sum commands (TwinCAT 2.10), where each attempt is one request per subscription; after three in a row, one Error says the PLC cannot carry the load |
| After an overload, the PLC drops everything again | heartbeat silence after a recovery | every wanted subscription is restored each time, in chunks of 100 as at the first subscribe; none is held back. Each collapse is logged at Error with the retry count, and retries back off as in the row above. A chunk that would leave the router below its reserve is skipped with `CodeRouterMemoryLow` and logged. |
| An on-change subscription (ServerOnChange, ServerOnChange2) stops while the heartbeat continues | **not detected**: its silence can be legitimate. An overloaded PLC can keep serving a few subscriptions at its limit and starve the rest after their first value (a CX8190 served 35-100 of 1000 on a 1 ms first task) | none |

The per-subscription checks and the warnings below run on the heartbeat watcher; a session started with `WithoutNotificationHeartbeat()` has none of them.

#### Warnings

Each is logged once per connection, unless the table says once per session.

| Message | Meaning | What to do |
|---|---|---|
| `notifications cannot arrive faster than the PLC's first task` | the CycleTime is shorter than the first task's cycle | make the fast task the first task, or accept the slower rate |
| `ServerCycle samples faster than the task that writes the variable` | most samples repeat the previous value, with fresh timestamps | use ServerOnChange, a CycleTime of at least the writing task's cycle, or ServerCycle2 |
| `subscriptions that sample faster than the first task with a long MaxDelay can fill the PLC's router` (TwinCAT 3, once per connection) | CycleTime 0 or below the first task's cycle, MaxDelay of 100 ms or more, projected 50,000 samples/s or more | a CycleTime of at least the first task's, a MaxDelay of 20 ms or less, or fewer subscriptions |
| `MaxDelay 0 at fast cycles sends one message per sample; smaller PLCs drop such subscriptions` (TwinCAT 3, once per connection) | MaxDelay 0 at cycles of 10 ms or less, projected 10,000 samples/s or more | set a MaxDelay; 20 ms gave a CX7000 eight times the subscriptions |
| `on-change subscriptions are checked every first-task cycle; this many can overload the PLC` (TwinCAT 3, once per connection) | on-change subscriptions times first-task cycles per second reach 200,000 | a slower first task, fewer subscriptions, or polling |
| `subscriptions with maxDelay 0 on a PLC whose first task runs faster than 1 ms may stop` (TwinCAT 3) | in tests the PLC deleted such subscriptions itself after about a second | set a maxDelay of 10 ms or more |
| `in-context notifications ignore the CycleTime` | ServerCycle2/ServerOnChange2 deliver at the owning task's cycle | use ServerCycle/ServerOnChange for a slower rate |
| `in-context mode not possible for this symbol` / `for some symbols` | a global with no task whose cycle equals its CycleTime, or TwinCAT 2: the standard mode is used with the requested CycleTime | set the CycleTime to one of the `taskCycles` to use that task |
| `notifications arrive far slower than their cycle; the PLC is not keeping up` | cyclic subscriptions delivered more than three times slower than expected over 30 s | fewer subscriptions, longer cycle times, structs instead of members |
| `the PLC's AMS router mailbox is full` | the PLC refused a request because its router queue is full | reduce the notification load; a small PLC may need a runtime restart |
| `cyclic subscriptions stopped delivering while the heartbeat continues` | the PLC dropped single cyclic subscriptions; they are re-subscribed | same as for slow delivery |
| `the PLC keeps dropping the subscriptions soon after each re-subscribe; it cannot carry this notification load` (Error) | three recoveries in a row lost the subscriptions again; retries back off up to 5 minutes | fewer notifications, structs instead of members, a longer CycleTime, or polling |
| `not subscribing: the PLC answered neither of two router reads` (Error) | before each chunk of a subscribe the router is read; when two reads in a row get no answer within the request timeout (`WithRequestTimeout`, default 5 s), the PLC is overloaded or unreachable, and the rest are skipped with `ErrRouterUnresponsive`. One lost answer is retried | subscribe again once the PLC answers; fewer notifications if it recurs |
| `the PLC router will have less than a quarter of its memory free after this subscribe` (once per session) | the router is filling up | fewer notifications, structs instead of members, or polling |
| `not subscribing all of these: the PLC router would be left with less than its reserve` (Error, every time) | some subscriptions were not sent; they carry `CodeRouterMemoryLow` | as above; on TwinCAT 2 do not raise the load further |
| `the PLC router is nearly full while subscriptions run` (Error, once per connection) | read every 10 s on the heartbeat: notifications the PLC cannot send pile up in its router | fewer subscriptions, a MaxDelay, no CycleTime 0, or poll; on TwinCAT 2 a full router stopped the runtime |
| `the PLC router has less than a quarter of its memory free while subscriptions run`, `the PLC router's free memory is falling fast while subscriptions run` (Warn, once per connection) | the router is filling up; falling fast means more than a quarter within a minute | as above |
| `this PLC has no online-change counter` (once per session) | online changes that change a type are only found by the check every minute | add TcSystem.lib to the TwinCAT 2 project, or load changes with a full download |
| `symbols changed on the PLC without an online-change signal` | the check every minute found changed symbols and re-subscribed them; values before may have been wrong | as above |
| `InContext mode not available for some symbols` (once per session, with the count) | ServerCycle2/ServerOnChange2 asked for symbols without a task context; they use the standard mode | use ServerCycle/ServerOnChange for those symbols |

## Process image I/O (experimental)

> **Warning:** Direct process image access bypasses the symbol table and writes raw bytes to I/O memory. Writing to the wrong offset can cause unexpected physical output changes (motors, valves, actuators). The PLC runtime may overwrite your changes on the next scan cycle. **For normal operation, use symbol-based access (`sess.ReadFromSymbol`/`sess.WriteToSymbol`).**

Process image methods live on `*Client` only — they are pure wire ops with no cache or notification dependency. Session users who need them construct a raw `*Client` via `Dial` alongside their `Session` (or use `Dial` exclusively if they never need cache-aware features).

```go
// Read 4 bytes from input image at byte offset 0
data, _ := client.ReadProcessInput(ctx, 0, 4)

// Read a single input bit (byte 2, bit 3)
val, _ := client.ReadProcessInputBit(ctx, 2, 3)

// Write to output image (use with extreme caution)
client.WriteProcessOutput(ctx, 10, []byte{0xFF})
client.WriteProcessOutputBit(ctx, 10, 0, true)

// Query input image size
size, _ := client.ReadProcessInputSize(ctx)
```

## Development

### Prerequisites

- Go 1.26+
- [golangci-lint](https://golangci-lint.run/docs/welcome/install/) v2.15.0, the version CI pins
- [gremlins](https://github.com/go-gremlins/gremlins), for `make mutation` only

### Before pushing

Run all checks locally — this mirrors what CI does on every PR:

```bash
make all        # format, lint, vet, test
```

Or run individual targets:

```bash
make fmt        # format code (gofumpt + gci, from .golangci.yml)
make lint       # run golangci-lint, including the integration-tagged files
make vet        # run go vet with no tags, integration and symbol_version_hardware
make test       # run tests
make test-race  # run tests with race detector
make test-cover # run tests with coverage report
make build      # build all packages
make mutation   # mutation-test the lines changed since main (BASE=<commit> to change)
```

### Lint policy

`.golangci.yml` is strict: govet with all analyzers, all staticcheck checks, gosec,
noctx, nilerr, revive rules and more. A pull request needs `0 issues`. A `//nolint`
must name the linter and say why (nolintlint checks this).

Some linters are listed but switched off, each with a comment in the config on
what fixing its findings would break: errname (renames exported error values),
contextcheck and containedctx (wait for the per-connection transport),
nonamedreturns, gocognit and nestif (wait for the restructure).

### Rules the tests check

Some rules are tests, so `make test` fails when code breaks them:

| Test | Rule |
|------|------|
| `TestCommentBlocksAtMostTwoLines` | Comments are at most 2 lines; doc comments on exported API at most 4. Older files keep a per-file count in `testdata/comment_blocks.txt` that may only go down. Make the code say it before writing a longer comment. |
| `TestNoWallClockArithmetic` | Durations use the monotonic clock. |
| `TestRequirementsTrace` | Every requirement names tests that exist (skipped where the requirements list is not checked out). |
| `Test*GridMatchesTable` | The state-table grids in the doc comments match the tables. |
| `TestErrorCatalogueMatchesDoc` | `ERRORS.md` matches the error-code catalog. |

Generated files are rewritten with a flag, and the diff shows what changed:

```bash
go test -run Grid -update-grids .                                       # state-table grids
go test -run ErrorCatalogue -update-errors .                            # ERRORS.md
go test -run TestCommentBlocks -update-comment-baseline .               # lower the comment baseline
```

### Mutation tests

`make mutation` runs [gremlins](https://github.com/go-gremlins/gremlins) on the lines
changed since a base commit. Each mutant runs the whole test suite (about 100 s), so
a run over the whole package takes hours; the changed lines of a pull request take
minutes. The script works in a fresh clone, because gremlins copies the directory
once per worker. Results go to `mutation-<commit>.json`.

### Network requirements

| Port | Protocol | Direction | Purpose | Configurable |
|------|----------|-----------|---------|--------------|
| 48898 | TCP | Client → PLC | ADS data (commands, responses, notifications) | Yes (`NewSession` port param) |
| 48899 | UDP | Client → PLC | AMS route registration (`WithRoute`) | No (Beckhoff fixed) |

Both ports must be open in firewalls between the client and PLC. If only TCP 48898 is open,
ADS works with pre-existing routes but `WithRoute` cannot register new ones.

### Docker / Container deployment

Only route credentials are needed — `WithHostIP` and `ADS_LOCAL_AMS` are optional:

```go
target, _ := ads.NewAMSAddress(targetAMS, 851)
sess, _ := ads.NewSession(ctx, ads.AMSEndpoint{IP: plcIP, Port: 48898, AMS: target},
    ads.WithRoute("my-route", "Administrator", "password"),
)
sess.Connect(ctx)
```

The PLC stores the UDP source IP (post-NAT) for the route, not the `computerName` from the
packet. Auto-derived NetID from the container IP works because ADS uses the existing TCP
connection for all communication including notifications.

> **Note:** Tested with TwinCAT 3 via Colima on macOS. More extensive testing across
> TwinCAT versions and container runtimes is ongoing. See `docs/PROTOCOL.md` for details.

### Integration tests

Integration tests require a real Beckhoff PLC on the network. They are gated behind a build tag and skipped by default.

**Environment file format** (`.env.integration.XXX`):

```bash
## Required
ADS_PLC_IP=192.168.0.1          # PLC IP address
ADS_TARGET_AMS=5.0.0.1.1.1      # PLC AMS NetID
ADS_TARGET_PORT=851              # AMS port (851 for TC3, 801 for TC2)

## Optional — auto-derived if omitted
ADS_LOCAL_AMS=192.168.0.100.1.1 # Local AMS NetID (default: auto from local IP)
ADS_HOST_IP=192.168.0.100       # IP the PLC uses to reach us

## Optional — for auto-creating AMS route
ADS_ROUTE_USER=Administrator     # PLC admin username
ADS_ROUTE_PASS=1                 # PLC admin password

## Optional — test-specific symbol names
ADS_WRITE_BOOL=GVL_WriteTest.bWriteBool
ADS_READ_COUNTER=GVL_ProcessData.nMasterCycleCounter
```

**Running integration tests:**

```bash
# Source env and run all integration tests against a PLC
set -a && source .env.integration && set +a
go test -tags integration -v -timeout 60s

# Run a specific test
go test -tags integration -run TestIntegrationConnect -v -timeout 30s
```

**Symbol browse test** (`sym_browse_test.go`) — connects to a PLC, loads all symbols slowly (chunked reads with delays to avoid disrupting real-time tasks), and writes a `.var` file documenting every symbol:

```bash
set -a && source .env.integration && set +a
go test -tags integration -run TestBrowseAllSymbols -v -timeout 60s
# → writes plc_192_168_0_1.var (filename derived from ADS_PLC_IP)
```

The `.var` files list all symbols with name, datatype, size, index group, offset, and comment.

### CI

CI runs on pull requests to `main` with 4 parallel jobs: lint, test (with coverage), test-race, and build (which also runs `go vet` with every build tag). All must pass before merging. Mutation tests and hardware tests do not run in CI.

## TODO

- **Enum string resolution**: Add an option to return enum constant names (e.g. `"RUNNING"`) instead of numeric values (e.g. `"2"`). Requires parsing enum constant values from the datatype table's extra data. Only possible for TC3 non-strict enums; TC3 strict enums and TC2 do not expose constant names in the datatype table.
- **TCP-based route registration**: Investigate whether AMS routes can be created via ADS system service commands over the existing TCP connection (AMS port 10000) instead of the UDP protocol (port 48899). This would eliminate the UDP 48899 firewall requirement and simplify deployment in locked-down networks. The Beckhoff `TcAmsRemoteMgr` service handles UDP route requests — a TCP equivalent may exist via the ADS system service but is unconfirmed.
- **In-process AMS router subpackage (`router/`)**: Embeddable Go AMS router that lets a single process host multiple `Session`s targeting the same PLC, and that doubles as a standalone daemon (`cmd/ads-router/`) front-end for multi-process deployments. Bypasses the TwinCAT 1-TCP-per-source-IP constraint (see §Limitations) without requiring Beckhoff's .NET `Beckhoff.TwinCAT.Ads.TcpRouter`. Lib internals already prepped: `AMSHeader` / `ParseAMSHeader` / `EncodeAMSHeader` wire codec exported, `NotificationHandler` callback type exported, `WithSkipRouteRegistration` option for router-fronted Sessions, `WithLocalBindIP` for multi-NIC host setups. Passthrough mode planned for v2.3.0 (no notification coalescing — each client gets its own PLC handle, matching Beckhoff's official TcpRouter behavior).

## License

MIT — see [LICENSE](LICENSE) for details.

Original ADS protocol implementation based on [go-native-ads](https://gitlab.com/xilix-systems-llc/go-native-ads) by Bob Klosinski.
