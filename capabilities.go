package ads

import "sync/atomic"

// capabilities: per-connection feature detection, zeroed per dial. sumReadCmd: 0 unchecked, a group
// constant, or 1 none. sum*State: 0 unchecked, 1 yes, 2 no (separate: Add may work without Delete).
type capabilities struct {
	sumReadCmd               atomic.Uint32
	sumWriteState            atomic.Uint32
	sumAddNotifState         atomic.Uint32
	sumDeleteNotifState      atomic.Uint32
	sumReadWriteState        atomic.Uint32
	chunkedDownloadSupported atomic.Bool
	chunkedDownloadChecked   atomic.Bool
}
