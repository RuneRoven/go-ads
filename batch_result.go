package ads

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Reasons the library, not the PLC, produced no value for a batch item. They sit in
// BatchItemError.Skipped, wrapping any cause, so errors.Is matches both.
var (
	// ErrBatchSymbolUnresolved: the symbol could not be resolved to an address,
	// so the item was never put on the wire.
	ErrBatchSymbolUnresolved = errors.New("symbol could not be resolved for batch")

	// ErrBatchValueUnserializable: the value could not be encoded for the symbol's type,
	// so the write never hit the wire (e.g. a type change under an online change).
	ErrBatchValueUnserializable = errors.New("value could not be serialized for batch write")

	// ErrBatchValueUnparsable: the PLC answered but the bytes did not decode
	// against the cached type — the shape an undetected online change takes.
	ErrBatchValueUnparsable = errors.New("batch value could not be parsed")

	// ErrBatchSymbolVanished: the cache entry disappeared mid-roundtrip
	// (loadSymbols swapped the cache), so the PLC's answer has nowhere to land.
	ErrBatchSymbolVanished = errors.New("symbol removed from cache during batch")

	// ErrBatchNoResult: the PLC's response carried fewer items than the request,
	// so this item has no verdict at all.
	ErrBatchNoResult = errors.New("no result returned for symbol")
)

// BatchItemError is the per-item failure of a batch read or write, with the same contract as
// SumNotificationResult: Skipped != nil means the library never sent it or could not use the
// answer and Error is meaningless; otherwise Error is the PLC's return code. Only failures appear.
type BatchItemError struct {
	// Symbol is the symbol name as the caller passed it.
	Symbol string
	// Error is the PLC's per-item return code. Meaningful only when Skipped is nil.
	Error ReturnCode
	// Skipped is non-nil when the library produced no value for this item.
	Skipped error
}

// String renders one item as "MAIN.a (code 0x710)" or "MAIN.a (skipped: ...)".
func (i BatchItemError) String() string {
	if i.Skipped != nil {
		return fmt.Sprintf("%s (skipped: %v)", i.Symbol, i.Skipped)
	}
	return fmt.Sprintf("%s (code 0x%X)", i.Symbol, uint32(i.Error))
}

// BatchError reports the items of a batch read or write that produced no value; successes stay
// in the call's map. It is the only error that leaves the map usable; any other means the
// transport failed and no outcome is known. Recover it with errors.As.
type BatchError struct {
	// Op is "read" or "write".
	Op string
	// Requested is how many symbols the caller asked for.
	Requested int
	// Succeeded is how many produced a valid result.
	Succeeded int
	// Items holds one entry per failed symbol, never empty.
	Items []BatchItemError
}

// maxNamedBatchItems caps the symbols an Error() string names; the full set is in Items.
const maxNamedBatchItems = 8

// Error names the failed symbols and their reasons.
func (e *BatchError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "batch %s: %d of %d symbols failed: ", e.Op, len(e.Items), e.Requested)
	for i, item := range e.Items {
		if i == maxNamedBatchItems {
			fmt.Fprintf(&b, " and %d more", len(e.Items)-i)
			break
		}
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(item.String())
	}
	return b.String()
}

// Unwrap exposes the library-side skip reasons so errors.Is can match the
// ErrBatch* sentinels through the BatchError. Per-item PLC codes are not
// unwrapped: a ReturnCode reached through errors.As would be indistinguishable
// from a call-level failure, which is the ambiguity this type exists to remove.
func (e *BatchError) Unwrap() []error {
	var errs []error
	for _, item := range e.Items {
		if item.Skipped != nil {
			errs = append(errs, item.Skipped)
		}
	}
	return errs
}

// sortBatchItems orders items by symbol name; the write path iterates a map, so otherwise
// the error text differs run to run.
func sortBatchItems(items []BatchItemError) []BatchItemError {
	sort.Slice(items, func(i int, j int) bool { return items[i].Symbol < items[j].Symbol })
	return items
}

// newBatchError builds the error for a batch that had at least one failure.
// Returns nil when items is empty, so call sites can return it unconditionally.
func newBatchError(op string, requested int, succeeded int, items []BatchItemError) error {
	if len(items) == 0 {
		return nil
	}
	return &BatchError{Op: op, Requested: requested, Succeeded: succeeded, Items: items}
}
