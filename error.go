package ads

import (
	"errors"
	"fmt"
)

// Error is how the library reports a failure: a stable code, who has to act,
// the operation, and the cause underneath. Match it with errors.Is on a Code or
// on one of the older Err* values; reach the PLC's ReturnCode with errors.As.
type Error struct {
	Code     Code
	Category Category
	Op       string
	Err      error
}

func (e *Error) Error() string {
	msg := fmt.Sprintf("%s (%s)", catalog[e.Code].doc, e.Code)
	if e.Op != "" {
		msg = e.Op + ": " + msg
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *Error) Unwrap() error { return e.Err }

// Is matches the error's own code, an *Error with the same code, and the older
// sentinel errors the catalog maps to that code.
func (e *Error) Is(target error) bool {
	switch t := target.(type) {
	case Code:
		return t == e.Code
	case *Error:
		return t.Code == e.Code
	default:
	}
	for _, s := range catalog[e.Code].sentinels {
		if target == s {
			return true
		}
	}
	return false
}

// newError builds an *Error for code, with the category the catalog gives it.
func newError(code Code, op string, err error) *Error {
	return &Error{Code: code, Category: categoryOf(code, err), Op: op, Err: err}
}

// categoryOf is the code's category, or for a code that carries a PLC answer
// the category of that answer's return code.
func categoryOf(code Code, err error) Category {
	def := catalog[code]
	var rc ReturnCode
	if def.byReturnCode && errors.As(err, &rc) {
		return returnCodeCategory(rc)
	}
	return def.category
}

// returnCodeCategories sorts the PLC's answers by who acts on them; any code not
// listed is the PLC's to fix (plc).
var returnCodeCategories = map[ReturnCode]Category{
	ReturnCode(0x0702): CategoryConfig,    // invalid index group
	ReturnCode(0x0703): CategoryConfig,    // invalid index offset
	ReturnCode(0x0704): CategoryConfig,    // access not permitted
	ReturnCode(0x0705): CategoryConfig,    // size not correct
	ReturnCode(0x0706): CategoryConfig,    // invalid parameter value
	ReturnCode(0x0707): CategoryTransient, // device not ready
	ReturnCode(0x0708): CategoryTransient, // device busy
	ReturnCode(0x070B): CategoryConfig,    // invalid parameter value
	ReturnCode(0x0710): CategoryConfig,    // symbol not found
	ReturnCode(0x0711): CategoryTransient, // symbol version invalid: reload
	ReturnCode(0x0713): CategoryConfig,    // transmission mode not supported
	ReturnCode(0x0714): CategoryTransient, // notification handle invalid
	ReturnCode(0x0715): CategoryTransient, // notification client unknown
	ReturnCode(0x0717): CategoryConfig,    // notification size too large
	ReturnCode(0x0719): CategoryTransient, // device timeout
	ReturnCode(0x071E): CategoryTransient, // request pending
	ReturnCode(0x0721): CategoryConfig,    // invalid array index
	ReturnCode(0x0722): CategoryTransient, // symbol not active: release and retry
	ReturnCode(0x0723): CategoryConfig,    // access denied
	ReturnCode(0x0734): CategoryConfig,    // outside the valid range
}

func returnCodeCategory(rc ReturnCode) Category {
	if c, ok := returnCodeCategories[rc]; ok {
		return c
	}
	return CategoryPLC
}

// plcVerdict gives err code when it is the PLC's answer; a transport failure
// keeps the code it already has.
func plcVerdict(code Code, op string, err error) error {
	var rc ReturnCode
	if !errors.As(err, &rc) {
		return fmt.Errorf("%s: %w", op, err)
	}
	return newError(code, op, err)
}

// invalidArg is the error for an argument or option the library cannot use.
func invalidArg(format string, args ...any) error {
	return newError(CodeConfigInvalidArgument, "", fmt.Errorf(format, args...))
}

// sentinel is an error constant: match it with errors.Is; no importer can reassign it.
type sentinel string

func (e sentinel) Error() string { return string(e) }

// Connection and session errors.
const (
	// ErrRouterMemoryLow marks a subscription the library did not send because
	// the PLC's AMS router would have been left with less than its reserve.
	ErrRouterMemoryLow sentinel = "subscribing would leave the PLC router too little memory"
	// ErrDisconnected indicates the underlying TCP connection is not available —
	// either Close() has been called or a reconnect has failed. Callers should use
	// errors.Is(err, ErrDisconnected) to detect this case. After Close, or once
	// reconnecting gave up, the error also matches ErrTransportClosed.
	ErrDisconnected sentinel = "connection is disconnected"
	// ErrRuntimeNotRunning is returned by symbol and subscription calls when the
	// system service reports the runtime is not in RUN. A refusal, not a retry: in
	// CONFIG the runtime port does not exist, so the call cannot succeed and attempting
	// it only yields a misleading AMS "port not found". The session keeps polling.
	ErrRuntimeNotRunning sentinel = "ads: PLC runtime is not in RUN"
	// ErrTransportClosed is returned by every Client method after the underlying
	// TCP transport has been closed (Close called, drop detected, dial failed).
	// Callers reconstruct a new *Client to re-establish.
	ErrTransportClosed sentinel = "ads: client transport closed"
	// ErrRouteNotServed reports a connection that was dropped without ever carrying
	// an AMS frame: the addressing or the route is the thing to look at. Distinct
	// from ErrEstablishedDropped so a consumer can branch without matching strings.
	ErrRouteNotServed sentinel = "connection dropped before the PLC served any frame"
	// ErrRouterUnresponsive reports a PLC whose AMS router answered nothing, on TCP
	// or UDP 48899, for long enough that the route could not be checked. Nothing to
	// fix: retry. Measured at ~8s after a client restart on a TC3 4024.
	ErrRouterUnresponsive sentinel = "the PLC's AMS router answered nothing; it is briefly unreachable, not misconfigured"
	// ErrEstablishedDropped reports a connection that had carried AMS frames and was
	// then dropped. The route existed, so suspect eviction by another client on this
	// host IP, a runtime restart, or the network path.
	ErrEstablishedDropped sentinel = "established connection dropped by the PLC or the network"
)

// Reasons a batch subscribe skipped an entry (SumNotificationResult.Skipped), wrapped with the
// symbol name; branch with errors.Is. Stranded/transport are retryable, duplicate/mismatch are not.
const (
	// ErrNotificationDuplicate — the symbol already has an active notification.
	ErrNotificationDuplicate sentinel = "symbol already subscribed"
	// ErrNotificationChannelMismatch — all notifications on one connection must
	// share a single updateReceiver channel.
	ErrNotificationChannelMismatch sentinel = "all notifications on a connection must use the same updateReceiver channel"
	// ErrNotificationSymbolVanished — the symbol left the cache between resolve
	// and commit (online change, or a concurrent LoadSymbols).
	ErrNotificationSymbolVanished sentinel = "symbol removed from cache during subscribe"
	// ErrNotificationStrandedByReload — the cache was reloaded mid-batch, so this registration is
	// gone. Retryable: re-subscribe.
	ErrNotificationStrandedByReload sentinel = "symbol cache reloaded during batch subscribe"
	// ErrNotificationTransportFailure — the batch could not be sent.
	ErrNotificationTransportFailure sentinel = "batch transport failure"
)

// Reasons the library, not the PLC, produced no value for a batch item. They sit in
// BatchItemError.Skipped, wrapping any cause, so errors.Is matches both.
const (
	// ErrBatchSymbolUnresolved: the symbol could not be resolved to an address,
	// so the item was never put on the wire.
	ErrBatchSymbolUnresolved sentinel = "symbol could not be resolved for batch"

	// ErrBatchValueUnserializable: the value could not be encoded for the symbol's type,
	// so the write never hit the wire (e.g. a type change under an online change).
	ErrBatchValueUnserializable sentinel = "value could not be serialized for batch write"

	// ErrBatchValueUnparsable: the PLC answered but the bytes did not decode
	// against the cached type — the shape an undetected online change takes.
	ErrBatchValueUnparsable sentinel = "batch value could not be parsed"

	// ErrBatchSymbolVanished: the cache entry disappeared mid-roundtrip
	// (loadSymbols swapped the cache), so the PLC's answer has nowhere to land.
	ErrBatchSymbolVanished sentinel = "symbol removed from cache during batch"

	// ErrBatchNoResult: the PLC's response carried fewer items than the request,
	// so this item has no verdict at all.
	ErrBatchNoResult sentinel = "no result returned for symbol"
)

// Internal causes; they never reach a caller unwrapped.
const (
	errStepBudget        sentinel = "the step ran out of its time budget"
	errConnectInProgress sentinel = "ads: Connect already in progress or session past Constructed state"
	// errRouteRegistered is why Connect wants a fresh connection right after registering.
	errRouteRegistered sentinel = "route registered; the PLC may reset connections from a NetID it did not know"
	// errTaskStatsUnsupported means the PLC answered neither with a task table nor
	// on the ports where a TwinCAT 2 runtime's tasks answer.
	errTaskStatsUnsupported sentinel = "the PLC exposes no task statistics"
	errReloadParked         sentinel = "ads: the auto-reload waits for the PLC to return to RUN"
	// errSumWriteUnsupported means the PLC has no SumWrite (0xF081).
	errSumWriteUnsupported sentinel = "SumWrite not supported by the PLC"
	// errSumReadWriteUnsupported marks a PLC that refused 0xF082 for this connection;
	// callers fall back to per-name lookups without logging it as a failure.
	errSumReadWriteUnsupported sentinel = "SumReadWrite (0xF082) refused by the PLC"
)
