# Concurrency

This page lists the session's locks, the order they may be taken in, and the goroutines the library starts with what ends each one. Read it before you add a lock, a channel or a `go` statement.

## Lock order

The arrows show which lock may be taken while another is already held. The lock on the left comes first. No pair may ever be taken in the opposite order.

```
resubscribeMu → notifications.lock
resubscribeMu → cache.lock
resubscribeMu → openMu → earlyMu
resubscribeMu → handleOrder.mu → cache.lock
                handleOrder.mu → notifications.lock   (via handleStaleDetection)
                handleOrder.mu → staleHandlesMu
resubscribeMu → plcTasksMu
resubscribeMu → spawnMu
spawnMu       → (lifecycle.waitGroup.Wait in tearDownAndReset)
```

**Never hold `notifications.lock` and `cache.lock` together.** Take `cache.lock`, release it, then take `notifications.lock`. `commitNotification` and `dispatchSample` show the pattern.

The following are leaf locks: nothing else is taken while one of them is held.
- `plcTasksMu`
- `staleHandlesMu`
- `orphanMu`
- `earlyMu`
- `reconnectMu`
- `ctxMu`
- `tx.chanMu`
- `peerMu`

| Lock | Guards | Rule |
|---|---|---|
| `resubscribeMu` | a whole resubscribe sequence (reconnect, dead-subscription recovery, stall recovery, heartbeat probe, auto-reload after an online change) | Taken first, never while holding another session lock. Auto-reload holds it across take, release, LoadSymbols and re-add, so a recovery cannot add chunks in between. |
| `notifications.lock` | `activeNotifications`, `pending`, `configsByKey`, `rates`, `notificationChannel`, `registered` | Every incoming sample needs it to look up its handle, so hold it briefly and never across a network request. |
| `handleOrder.mu` | one handle's `lastStamp` | Held while a sample is checked, parsed and sent. That send never blocks: `deliverNotification` uses `select` with `default`. |
| `cache.lock` | `symbols`, `datatypes`, `missingTypes`, symbol fields | Never across a network request. See the datatypes rule below. |
| `plcTasksMu` | the cached task table and the warnings already given per connection | Held across task-table reads. Only `checkNotificationCycles` and `TaskStats` take it while reading, and one failed read ends the reads for that call. Never take it while holding `notifications.lock`, because `commitNotification` calls `expectedInterval` before taking that lock. |
| `openMu` → `earlyMu` | open subscribe windows / samples buffered during a subscribe | Nested only in `endSubscribe`. |
| `spawnMu` | admission to the lifecycle WaitGroups, and `close(closedCh)` | `tearDownAndReset` holds it across `lifecycle.waitGroup.Wait()`. So no goroutine in that group may take `spawnMu` or start another tracked goroutine; orphan deletes do neither. |
| `ctxMu` | `lifecycle.ctx` and its cancel function | Read-locked for snapshots. Write-locked only after the Wait in `tearDownAndReset`. |

### Shared maps read after unlocking

`writeToNode`, `writeMultipleSymbolsRetry` and `SymbolView.BaseTypeName` copy `cache.datatypes` under `cache.lock` and read the copy after unlocking. **Therefore `cache.datatypes` is replaced, never edited in place.** `ensureTypes` builds a new map holding the old entries plus the new ones and swaps it in.

A symbol's `Children` is read without a lock. **Therefore a symbol is linked before it enters `cache.symbols`**: `getSymbol` and `prefetchUnknown` call `ensureTypes` before they insert it. If the epoch changed during resolution, the symbol is not inserted.

## Goroutines

| Goroutine | Started by | Ends when | Waited by |
|---|---|---|---|
| `listen`, `transmitWorker`, `notifWorker`, `recvWorker` ×N | `Client.startWorkers` | the client's context is cancelled or its socket fails | `Client.waitGroup`, in `Close` and in `tearDownAndReset` |
| notification shards ×8 | `notifWorker` | `notifWorker` closes their channels when it returns | `notifWorker`'s own WaitGroup, so it is covered by the client's |
| peer reader | `AcceptPeerConn` | its socket closes or the context is cancelled | `closePeerConns` |
| orphan delete | `tryOrphanDelete`, through `trackGoroutine` | a 5 s RPC limit, or the context is cancelled | `lifecycle.waitGroup` |
| heartbeat watcher | `startHeartbeatWatch`, once per session | `closedCh` | `heartbeatWG`. It keeps running across reconnects, including one it starts itself. |
| runtime-state watch | `stateOnce` | `closedCh` | `stateWG` |
| peer accept loop | `startPeerListener` | the listener closes | `peerWG` |
| `triggerReconnect` → `Reconnect` | the heartbeat watcher and the transport workers | success, giving up, or `closedCh` | `Close` waits on `reconnectDone` for at most 10 s |
| single Adds and Deletes, 4 at most (`inFlight`) | `sumAddNotificationFallback` and `sumDeleteNotificationFallback`, on a PLC without sum commands | the request returns: a reply, its timeout, or the cancelled context | `inFlight` waits for every one it started before returning. It reports results in index order on the caller's goroutine, and result *i* is reported before request *i*+4 starts, so `onItem` binds each handle at most 3 Adds late. A first sample that arrives before its handle is bound is parked and replayed, not dropped. |
| AddRoute UDP | `AddRoute` | its own 5 s deadline | none; it uses a buffered result channel, so it never blocks |
| user callbacks (`onDisconnect`, `onReconnect`, version callback) and `autoReloadOnStaleDetection` | the event | the callback returns | none, by design. They must not block on the session. |

These goroutines never block on a send:
- Delivery to the caller's channel is non-blocking. A full channel drops the sample and logs it.
- The shards are fed only by `notifWorker`, which closes them, so nothing sends after the close.
- On teardown the shards drain what is already queued (at most 8 × 4096 samples) before exiting.

## Tests that guard this

| Test | Checks |
|---|---|
| `TestGoroutines_SessionLifecycleUnderLoadLeavesNone` | No library goroutine survives Close after subscribe, a notification flood over the socket and 5 reconnects, both with the consumer reading and with its channel full. |
| `TestHeartbeat_WatcherSurvivesTransportEscalation` | The watcher is still running after the reconnect it triggered. |
| `TestCommitNotification_DoesNotHoldDispatchWhileWaitingForTasks` | `notifications.lock` stays free while a commit waits for `plcTasksMu`. |
| `TestOnDemandTypes_NewTypeLeavesSnapshotsUntouched` | `cache.datatypes` is replaced, not edited. |
| `TestOnDemandTypes_ConcurrentCallerGetsLinkedSymbol` | A symbol is published only after it is linked. |
| `TestOnDemandTypes_ReloadDuringLookupKeepsUnlinkedOut` | A reload during resolution keeps the symbol out of the new cache. |

Run them with `-race`.
