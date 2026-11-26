package ads

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
)

// transport owns the TCP socket, per-invoke request multiplexing, and the
// channels listen and transmit use. recvQueue + recvWorkers are a bounded pool for
// inbound notifications and responses: listen used to spawn a goroutine per
// packet, unbounded under a misbehaving PLC. Overflow is dropped with a Warn.
type transport struct {
	connMu         sync.Mutex   // protects connection field against concurrent Close/Reconnect
	chanMu         sync.RWMutex // protects sendChannel and systemResponse against concurrent access during reconnect
	connection     net.Conn
	sendChannel    chan []byte
	systemResponse chan []byte
	recvQueue      chan []byte // bounded inbound packet queue feeding recvWorkers
	notifQueue     chan []byte // notification frames, kept in arrival order

	currentRequest    atomic.Uint32
	activeRequestLock sync.Mutex // protects activeRequests against concurrent map access
	activeRequests    map[uint32]chan amsReply

	// disconnected reflects whether the underlying socket is usable for
	// sending. Flipped to false by Client.Dial after a successful TCP dial
	// (and by Session.dialAndStart on reconnect); flipped to true on
	// triggerReconnect, Reconnect entry, resetForRetry, and Close.
	// Lives on transport so the transport-down signal is co-located with the
	// socket it represents (rather than on a lifecycle struct that doesn't
	// own the connection).
	disconnected atomic.Bool
}

// recvWorkerCount is the number of goroutines consuming recvQueue. Each
// worker handles one packet at a time end-to-end. Sizing: high enough that
// notification storms don't bottleneck on cache.lock contention, low enough
// that a runaway PLC can't allocate goroutines without bound.
const recvWorkerCount = 16

// recvQueueSize is the buffer between listen and recvWorkers. Beyond this,
// listen drops packets with a Warn log.
const recvQueueSize = 256

// notifQueueSize buffers notification frames ahead of the splitter; beyond it,
// listen drops frames with a Warn log, like recvQueue.
const notifQueueSize = 1024

// notifShardCount workers dispatch notification samples, each owning the
// handles that map to it; notifShardQueue buffers samples per worker.
const (
	notifShardCount = 8
	notifShardQueue = 4096
)

// amsReply is one response handed back to the goroutine that issued the request.
//
// It carries the AMS header's ErrorCode alongside the payload because that field
// was previously discarded entirely: an AMS-level rejection (target port not found,
// no runtime, invalid NetID) arrives with a body that is not a valid response, and
// parsing it anyway produced fabricated diagnostics — a read of index group 0xF008
// reporting "0xF008: unknown error code", which is the group, not a code.
type amsReply struct {
	data   []byte
	amsErr ReturnCode
}

// payload returns the response body, or the AMS-level error the router reported --
// in which case the request never reached a service that could answer, so the body
// is not a response. Returned as an AMSError, not a bare ReturnCode: this is where
// the two provenances used to become indistinguishable, and the abort guards tell
// them apart by type.
func (r amsReply) payload() ([]byte, error) {
	if r.amsErr != 0 {
		return nil, routerError(r.amsErr)
	}
	return r.data, nil
}

// routerCodes names the router rejections a caller acts on differently.
var routerCodes = map[ReturnCode]Code{
	ReturnCodeGlobalInsertMailboxError: CodeRouterMailboxFull,
	ReturnCodeRouterMailboxFull:        CodeRouterMailboxFull,
	ReturnCodeGlobalTargetPortNotFound: CodeTargetPortNotFound,
	ReturnCodeGlobalTargetNotFound:     CodeTargetUnreachable,
}

// routerError is the router's rejection, under its code when it has one.
func routerError(rc ReturnCode) error {
	code, ok := routerCodes[rc]
	if !ok {
		return AMSError{Code: rc}
	}
	return newError(code, "", AMSError{Code: rc})
}

// requestAborted is the error for a request whose context ended first.
func requestAborted(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return newError(CodeRequestTimeout, "", err)
	}
	return newError(CodeRequestCancelled, "", err)
}

// transportClosed is the error for a request on a connection that is gone.
func transportClosed() error { return newError(CodeTCPClosed, "", nil) }

// AMSError is a rejection from the AMS router, not a verdict about any ADS item:
// the request never reached a service that could answer. A system in CONFIG
// answers 0x06 for every request to a runtime port. Branch with errors.Is against
// the ReturnCode constants, or read Code off the typed value.
type AMSError struct {
	Code ReturnCode
}

func (e AMSError) Error() string { return "AMS router: " + e.Code.String() }

// Is makes errors.Is(err, ReturnCodeX) match the router's code without making a
// router rejection indistinguishable from an ADS device verdict.
//
// There is deliberately no Unwrap: errors.As traverses it, and every abort guard
// in this package asks errors.As(err, &ReturnCode) to mean "the device answered
// about my item". Unwrapping to Code would put the router back inside that
// answer — which is the bug this type exists to close, so do not add one.
func (e AMSError) Is(target error) bool {
	rc, ok := target.(ReturnCode)
	return ok && rc == e.Code
}
