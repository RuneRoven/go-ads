# Concurrency

This page lists the session's locks, the order they may be taken in, and the goroutines the library starts with what ends each one. Read it before you add a lock, a channel or a `go` statement.

Most session state has no lock: the shell goroutine owns it (see [IMPLEMENTATION.md](IMPLEMENTATION.md#architecture)). The locks below guard what other goroutines must read without asking the shell: the dispatch path, public reads and the transport. `TestSyncBudget_NeverGrows` pins their number; it may only go down.

## Rules

- **Only the shell starts session goroutines**, through `sh.spawn`. Each one is counted in `sess.wg` before it starts, and Close waits for `sess.wg` once. Code off the shell uses `sess.goViaShell`, which refuses after Close.
- **Never `postWait` from the shell goroutine.** It waits for the shell and deadlocks. Shell code calls the shell-side variant (for example `sh.requestedNames`, not `sess.requestedNames`).
- **Never hold `notifications.lock` and `cache.lock` together.** Take `cache.lock`, release it, then take `notifications.lock`. The dispatch path in `notif_client.go` shows the pattern.
- **No lock across a network request**, except `plcTasksMu` (see the table).

## Lock order

The arrows show which lock may be taken while another is held. The left one comes first.

```
handleOrder.mu → cache.lock
handleOrder.mu → notifications.lock    (consumeStaleFlag, handleStaleDetection)
handleOrder.mu → onlineChange.mu       (onlineChangeChecking)
```

All other locks are leaves: nothing else is taken while one is held.

| Lock | Guards | Rule |
|---|---|---|
| `notifications.lock` | `activeNotifications` (the dispatch map), `rates`, `notificationChannel` | Every sample takes it to look up its handle; hold it briefly. The shell writes the dispatch map; Close's fallback is the one other writer. |
| `handleOrder.mu` | one handle's `lastStamp` | Held while a sample is checked, parsed and sent. The send never blocks: `deliverNotification` uses `select` with `default`. |
| `cache.lock` | `symbols`, `datatypes`, `missingTypes`, symbol fields, `symbolVersion` | Never across a network request. See the maps rule below. |
| `earlyMu` | open subscribe windows and samples buffered while a subscribe is in flight | Leaf. |
| `orphanMu` | `orphanSeen`, the last report time per orphan handle | Leaf. |
| `onlineChange.mu` | the last counter value and the running check | Leaf except under `handleOrder.mu`. |
| `plcTasksMu` | the cached task table and the warnings already given per connection | Held across task-table reads on purpose. Never take it while holding `notifications.lock`. |
| `sourceMu` | the session's source AMS address | Public `AddRoute` reads it from any goroutine. |
| `peerMu` (Session) | the peer listener | Close stops the listener without the shell. |
| `callbacks.mu` | the user-callback queue | Leaf. |
| `loggate.mu` | the log gate's state | Leaf. |
| `Client.notifyMu`, `Client.ondropMu` | the Client's notification handler and drop callback | Read-locked on the hot path. |
| `Client.peerMu` | adopted peer sockets | Adds to the Client's WaitGroup happen under it. |
| `tx.connMu` | the socket and the Client's source address | Leaf. |
| `tx.activeRequestLock` | `activeRequests`, keyed by invoke ID | Leaf. |

### Shared maps read after unlocking

`writeToNode`, `writeMultipleSymbolsRetry` and `SymbolView.BaseTypeName` copy `cache.datatypes` under `cache.lock` and read the copy after unlocking. **Therefore `cache.datatypes` is replaced, never edited in place.** `ensureTypes` builds a new map holding the old entries plus the new ones and swaps it in.

A symbol's `Children` is read without a lock. **Therefore a symbol is linked before it enters `cache.symbols`**: `getSymbol` and `prefetchUnknown` call `ensureTypes` before they insert it. If the epoch changed during resolution, the symbol is not inserted.

## Goroutines

| Goroutine | Started by | Ends when | Waited by |
|---|---|---|---|
| shell | first use (`startShell`, under `shellOnce`) | Close | `sess.wg` |
| workers: dial, route, load, reconcile pass, delete, state poll, stale check, diagnostics | `sh.spawn` | their ctx (set by the shell) ends or the step returns | `sess.wg` |
| `listen`, `transmitWorker`, `notifWorker`, `recvWorker` ×N | `Client.startWorkers` | the client's context is cancelled or its socket fails | `Client.waitGroup`, in `closeClient` and in Close |
| notification shards ×8 | `notifWorker` | `notifWorker` closes their channels when it returns | `notifWorker`'s own WaitGroup, so the client's covers it |
| peer accept loop | `startPeerListener` | the listener closes | `peerWG` |
| reply after a teardown | conn shell, when a reply must wait for a socket close | the teardown ends | `lateReplies` |
| AddRoute UDP | `AddRoute` | its own 5 s deadline | none; it uses a buffered result channel, so it never blocks |
| single Adds and Deletes, 4 at most (`inFlight`) | the sum-command fallbacks on a PLC without sum commands | the request returns | `inFlight` waits for every one it started |
| user callbacks | the callbacks goroutine (`callbacks.run`) | Close | Close stops it |
| close on stale detection | `SymbolVersionClose` | Close returns | none, by design |

These goroutines never block on a send:
- Delivery to the caller's channel is non-blocking. A full channel drops the sample and logs it.
- The shards are fed only by `notifWorker`, which closes them, so nothing sends after the close.
- Reports to the shell from dispatch use `trySend` or a one-slot kick channel (`staleKick`, `countKick`), so a busy shell never stalls the reader.

## Tests that guard this

| Test | Checks |
|---|---|
| `TestSyncBudget_NeverGrows` | The number of mutexes, atomics and WaitGroups does not grow. |
| `TestGoViaShell_NothingStartsAfterClose` | No goroutine starts after Close's Wait. |
| `TestGoroutines_SessionLifecycleUnderLoadLeavesNone` | No library goroutine survives Close after subscribe, a notification flood over the socket and 5 reconnects, both with the consumer reading and with its channel full. |
| `TestHeartbeat_WatcherSurvivesTransportEscalation` | Heartbeat checks go on after the reconnect they triggered. |
| `TestOnDemandTypes_NewTypeLeavesSnapshotsUntouched` | `cache.datatypes` is replaced, not edited. |
| `TestOnDemandTypes_ConcurrentCallerGetsLinkedSymbol` | A symbol is published only after it is linked. |
| `TestOnDemandTypes_ReloadDuringLookupKeepsUnlinkedOut` | A reload during resolution keeps the symbol out of the new cache. |

Run them with `-race`.
