package ads

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
)

// transport owns the TCP socket, per-invoke request multiplexing and the listen/transmit
// channels. recvQueue + recvWorkers are a bounded inbound pool; overflow is dropped with a Warn.
type transport struct {
	connMu         sync.Mutex // guards connection and the Client's source address
	connection     net.Conn
	sendChannel    chan []byte
	systemResponse chan []byte
	recvQueue      chan []byte // bounded inbound packet queue feeding recvWorkers
	notifQueue     chan []byte // notification frames, kept in arrival order

	invokeIDs         *atomic.Uint32 // shared by a session's Clients: an ID never repeats
	ownIDs            atomic.Uint32  // used when invokeIDs is nil
	activeRequestLock sync.Mutex     // protects activeRequests against concurrent map access
	activeRequests    map[uint32]chan amsReply

	// disconnected: socket unusable for sending. False after Dial/dialAndStart succeed;
	// true on a drop report, the conn table's closeClient, and Close.
	disconnected atomic.Bool
}

// recvWorkerCount is the goroutines consuming recvQueue: enough to avoid cache.lock
// bottlenecks in notification storms, few enough to bound a runaway PLC.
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

// amsReply is one response plus the AMS header ErrorCode: an AMS-level rejection
// (no port, no runtime, bad NetID) carries a body that is not a response; never parse it.
type amsReply struct {
	data   []byte
	amsErr ReturnCode
}

// payload returns the response body, or the router's AMS-level error (body is not a
// response). It is an AMSError, not a ReturnCode, so abort guards can tell them apart by type.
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

// isTransportClosed reports a closed client or session: no request can be sent.
func isTransportClosed(err error) bool {
	return errors.Is(err, CodeTCPClosed) || errors.Is(err, CodeSessionClosed)
}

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
// No Unwrap on purpose: abort guards read errors.As(err, &ReturnCode) as "the device
// answered about my item"; unwrapping to Code would break that. Do not add one.
func (e AMSError) Is(target error) bool {
	rc, ok := target.(ReturnCode)
	return ok && rc == e.Code
}

// nextInvokeID numbers a request; IDs never repeat across a session's Clients.
func (t *transport) nextInvokeID() uint32 {
	if t.invokeIDs != nil {
		return t.invokeIDs.Add(1)
	}
	return t.ownIDs.Add(1)
}
