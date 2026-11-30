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

// The v2.3 sentinels. Each is matched by the codes named in its Deprecated line;
// errors.Is keeps working for old callers until the next major version.
const (
	// ErrRouterMemoryLow: a subscription not sent: the PLC router would drop below its reserve.
	//
	// Deprecated: match CodeRouterMemoryLow with errors.Is.
	ErrRouterMemoryLow sentinel = "subscribing would leave the PLC router too little memory"
	// ErrDisconnected: no connection: not connected yet, closed, or reconnecting gave up.
	//
	// Deprecated: match CodeSessionDisconnected, CodeSessionNotConnected or CodeSessionClosed with errors.Is.
	ErrDisconnected sentinel = "connection is disconnected"
	// ErrRuntimeNotRunning: the PLC runtime is not in RUN.
	//
	// Deprecated: match CodeRuntimeNotRunning with errors.Is.
	ErrRuntimeNotRunning sentinel = "ads: PLC runtime is not in RUN"
	// ErrTransportClosed: the client's transport is closed.
	//
	// Deprecated: match CodeTCPClosed or CodeSessionClosed with errors.Is.
	ErrTransportClosed sentinel = "ads: client transport closed"
	// ErrRouteNotServed: dropped before any frame: check the route and addressing.
	//
	// Deprecated: match CodeRouteNotServed with errors.Is.
	ErrRouteNotServed sentinel = "connection dropped before the PLC served any frame"
	// ErrRouterUnresponsive: the PLC's AMS router answered nothing; retry.
	//
	// Deprecated: match CodeRouterUnresponsive with errors.Is.
	ErrRouterUnresponsive sentinel = "the PLC's AMS router answered nothing; it is briefly unreachable, not misconfigured"
	// ErrEstablishedDropped: a connection that had carried frames was dropped.
	//
	// Deprecated: match CodeTCPDroppedEstablished with errors.Is.
	ErrEstablishedDropped sentinel = "established connection dropped by the PLC or the network"
	// ErrNotificationDuplicate: the symbol already has a subscription.
	//
	// Deprecated: match CodeNotifDuplicate with errors.Is.
	ErrNotificationDuplicate sentinel = "symbol already subscribed"
	// ErrNotificationChannelMismatch: all subscriptions of a session share one update channel.
	//
	// Deprecated: match CodeNotifChannelMismatch with errors.Is.
	ErrNotificationChannelMismatch sentinel = "all notifications on a connection must use the same updateReceiver channel"
	// ErrNotificationSymbolVanished: the symbol left the cache during the subscribe.
	//
	// Deprecated: match CodeNotifSymbolVanished with errors.Is.
	ErrNotificationSymbolVanished sentinel = "symbol removed from cache during subscribe"
	// ErrNotificationStrandedByReload: a reload during the batch subscribe stranded this entry.
	//
	// Deprecated: match CodeNotifSymbolVanished with errors.Is.
	ErrNotificationStrandedByReload sentinel = "symbol cache reloaded during batch subscribe"
	// ErrNotificationTransportFailure: the batch subscribe could not be sent.
	//
	// Deprecated: match CodeNotifAddTransportFailed with errors.Is.
	ErrNotificationTransportFailure sentinel = "batch transport failure"
	// ErrBatchSymbolUnresolved: the batch item's symbol could not be resolved.
	//
	// Deprecated: match CodeSymbolNotFound with errors.Is.
	ErrBatchSymbolUnresolved sentinel = "symbol could not be resolved for batch"
	// ErrBatchValueUnserializable: the batch item's value could not be encoded.
	//
	// Deprecated: match CodeValueUnserializable with errors.Is.
	ErrBatchValueUnserializable sentinel = "value could not be serialized for batch write"
	// ErrBatchValueUnparsable: the batch item's bytes did not decode.
	//
	// Deprecated: match CodeValueUnparsable with errors.Is.
	ErrBatchValueUnparsable sentinel = "batch value could not be parsed"
	// ErrBatchSymbolVanished: the symbol left the cache during the batch.
	//
	// Deprecated: match CodeSymbolCacheStranded with errors.Is.
	ErrBatchSymbolVanished sentinel = "symbol removed from cache during batch"
	// ErrBatchNoResult: the PLC answered no result for the batch item.
	//
	// Deprecated: match CodeReadNoResult or CodeWriteNoResult with errors.Is.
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
