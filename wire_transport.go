package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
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

type amsTCPHeader struct {
	Unknown1 uint8
	System   uint8
	Length   uint32
}

// AMSHeader is the 32-byte little-endian ADS frame header: Target@0 and Source@8 (NetID 6 +
// Port 2), CommandID@16, State flags@18, Data length@20 (payload after the header), ErrorCode@24,
// InvokeID@28. Exported so routers and proxies can parse and re-encode frames.
type AMSHeader struct {
	Target    AMSAddress
	Source    AMSAddress
	Command   CommandID
	State     uint16
	Length    uint32
	ErrorCode uint32
	InvokeID  uint32
}

// AMSHeaderSize is the on-wire size of an AMSHeader in bytes.
const AMSHeaderSize = 32

// MaxAMSPayloadSize bounds a parsed AMSHeader Length. ADS defines no ceiling; this defensive
// cap rejects corrupt or hostile frames before they cause slice-bounds panics downstream.
const MaxAMSPayloadSize = 32 * 1024 * 1024 // 32 MiB

// ParseAMSHeader decodes the AMS header at the front of b; the caller strips any 6-byte
// AMS-over-TCP length prefix. Errors if b is shorter than AMSHeaderSize or Length exceeds
// MaxAMSPayloadSize. The payload is b[AMSHeaderSize : AMSHeaderSize+int(h.Length)].
func ParseAMSHeader(b []byte) (AMSHeader, error) {
	var h AMSHeader
	if len(b) < AMSHeaderSize {
		return h, newError(CodeFrameMalformed, "", fmt.Errorf("header %d bytes, need %d", len(b), AMSHeaderSize))
	}
	if err := binary.Read(bytes.NewReader(b[:AMSHeaderSize]), binary.LittleEndian, &h); err != nil {
		return h, coded(CodeFrameMalformed, "ParseAMSHeader", err)
	}
	if h.Length > MaxAMSPayloadSize {
		return h, newError(CodeFrameMalformed, "", fmt.Errorf("payload length %d exceeds MaxAMSPayloadSize %d", h.Length, MaxAMSPayloadSize))
	}
	return h, nil
}

// EncodeAMSHeader serializes an AMSHeader to its 32-byte wire form.
// No length prefix is added; callers wrap with the 6-byte AMS-over-TCP
// header (1 unknown + 1 system + 4 length) when sending over TCP.
func EncodeAMSHeader(h AMSHeader) []byte {
	buf := make([]byte, 0, AMSHeaderSize)
	w := bytes.NewBuffer(buf)
	_ = binary.Write(w, binary.LittleEndian, h)
	return w.Bytes()
}

// ParseNetID converts a dotted-notation NetID string (e.g. "192.168.1.1.1.1")
// to a 6-byte array. Returns an error if the string is malformed (wrong
// number of parts or non-numeric values).
func ParseNetID(source string) ([6]byte, error) {
	var result [6]byte
	var err error
	parts := strings.Split(source, ".")
	if len(parts) != 6 {
		return result, invalidArg("invalid NetID %q: expected 6 dot-separated parts, got %d", source, len(parts))
	}
	for i, a := range parts {
		value, e := strconv.ParseUint(a, 10, 8)
		if e != nil {
			return result, invalidArg("invalid NetID %q: part %d (%q): %w", source, i, a, e)
		}
		result[i] = byte(value)
	}
	return result, err
}

// NewAMSAddress parses a dotted-notation NetID string plus a uint16 port
// into an AMSAddress. The typical TwinCAT 3 PLC runtime listens on port
// 851 (PortR0PlcTc3).
func NewAMSAddress(netID string, port uint16) (AMSAddress, error) {
	id, err := ParseNetID(netID)
	if err != nil {
		return AMSAddress{}, err
	}
	return AMSAddress{NetID: id, Port: port}, nil
}

// NetIDString returns the AMS NetID in dotted notation
// (e.g. "192.168.1.1.1.1"). Use String for the full "NetID:Port" form.
func (a AMSAddress) NetIDString() string {
	return fmt.Sprintf("%d.%d.%d.%d.%d.%d", a.NetID[0], a.NetID[1], a.NetID[2], a.NetID[3], a.NetID[4], a.NetID[5])
}

// String returns "NetID:Port" in dotted notation, e.g. "1.2.3.4.1.1:851".
func (a AMSAddress) String() string {
	return fmt.Sprintf("%s:%d", a.NetIDString(), a.Port)
}

// Equal reports whether a and other have the same NetID and Port.
func (a AMSAddress) Equal(other AMSAddress) bool {
	return a.NetID == other.NetID && a.Port == other.Port
}

// encode lives on *Client. Session callers reach it via s.client.encode
// at the rare sites still on Session.
func (c *Client) encode(command CommandID, data []byte, invokeID uint32) ([]byte, error) {
	return c.encodeTo(c.target, command, data, invokeID)
}

// encodeTo is encode addressed to an explicit target. Other AMS ports on the device share
// this connection: the router allows only one TCP connection per remote IP.
func (c *Client) encodeTo(target AMSAddress, command CommandID, data []byte, invokeID uint32) ([]byte, error) {
	// Snapshot source under lock: setSource replaces it after a local-mode handshake,
	// possibly mid-flight. target is never mutated after construction.
	c.tx.connMu.Lock()
	source := c.source
	c.tx.connMu.Unlock()
	tcpHeader := &amsTCPHeader{
		Unknown1: 0,
		System:   0,
		Length:   uint32(AMSHeaderSize + len(data)),
	}
	header := &AMSHeader{
		Target:    target,
		Source:    source,
		Command:   command,
		State:     uint16(4),
		Length:    uint32(len(data)),
		ErrorCode: uint32(0),
		InvokeID:  invokeID,
	}

	buff := new(bytes.Buffer)
	if err := binary.Write(buff, binary.LittleEndian, tcpHeader); err != nil {
		return nil, newError(CodeFrameEncodeFailed, "", err)
	}
	if err := binary.Write(buff, binary.LittleEndian, header); err != nil {
		return nil, newError(CodeFrameEncodeFailed, "", err)
	}
	if err := binary.Write(buff, binary.LittleEndian, data); err != nil {
		return nil, newError(CodeFrameEncodeFailed, "", err)
	}
	return buff.Bytes(), nil
}
