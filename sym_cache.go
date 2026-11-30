package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// symbolCache holds the connection-level symbol map, datatype table and load state.
// lock also covers parse(), which rewrites symbols in place.
type symbolCache struct {
	// Never hold with notifications.lock. Publishing a *symbol resolved before a roundtrip MUST
	// capture sessionFSM.epoch first, then recheck (a swap bumps it, an on-demand insert does not).
	lock               sync.Mutex
	symbols            map[string]*symbol
	datatypes          map[string]SymbolUploadDataType
	symbolVersion      uint8
	onDemandSymbols    map[string]bool
	symbolListLoaded   bool
	symbolsFullyLoaded bool
	datatypesLoaded    bool
	// missingTypes are types the PLC could not resolve by name (0xF011); not
	// asked for again until the next reload clears them.
	missingTypes map[string]bool
}

// symbolKey lowercases a symbol name for map lookup: TwinCAT names are case-insensitive;
// TC2 returns uppercase, TC3 preserves casing.
func symbolKey(name string) string { return strings.ToLower(name) }

// cString cuts b at its first NUL. TC2 2.11 counts the terminator in
// NameLength for struct members and array elements.
func cString(b []byte) string {
	if i := bytes.IndexByte(b, 0); i >= 0 {
		b = b[:i]
	}
	return string(b)
}

// normalizeStringDataType collapses "STRING(80)"/"WSTRING(255)" to "STRING"/"WSTRING";
// any other name is returned unchanged.
func normalizeStringDataType(dt string) string {
	switch {
	case len(dt) >= 7 && dt[:7] == "WSTRING":
		return "WSTRING"
	case len(dt) >= 6 && dt[:6] == "STRING":
		return "STRING"
	default:
		return dt
	}
}

type datatypeEntry struct {
	EntryLength   uint32
	Version       uint32
	HashValue     uint32
	TypeHashValue uint32
	Size          uint32
	Offs          uint32
	DataType      uint32
	Flags         uint32
	NameLength    uint16
	TypeLength    uint16
	CommentLength uint16
	ArrayDim      uint16
	SubItems      uint16
}

type datatypeArrayInfo struct {
	LBound   uint32
	Elements uint32
}

type SymbolUploadDataType struct {
	DatatypeEntry datatypeEntry
	Name          string
	DataType      string
	Comment       string
	Children      map[string]*SymbolUploadDataType
}

type symbolEntry struct {
	EntryLength   uint32
	IGroup        uint32
	IOffs         uint32
	Size          uint32
	DataType      uint32
	Flags         uint32
	NameLength    uint16
	TypeLength    uint16
	CommentLength uint16
}

type symbolUploadSymbol struct {
	SymbolEntry symbolEntry
	Name        string
	DataType    string
	Comment     string
	Children    map[string]*symbolUploadSymbol
}

type SymbolUploadInfo struct {
	SymbolCount    uint32
	SymbolLength   uint32
	DataTypeCount  uint32
	DataTypeLength uint32
	ExtraCount     uint32
	ExtraLength    uint32
}

// symbol is the cache record (callers see SymbolView). Metadata and the Parent/Children tree are
// immutable; Value, Valid, ValueParsed, LastUpdateTime and Handle (zeroed on reload) need the lock.
type symbol struct {
	FullName       string
	LastUpdateTime time.Time
	Name           string
	DataType       string
	Comment        string
	Handle         uint32
	Group          uint32
	Offset         uint32
	Length         uint32
	BaseType       ADSDataType // protocol ADST_ code (e.g., ADSTReal32=4 for REAL)
	Flags          SymbolFlag
	ContextMask    uint8 // PLC task context (bits 8-11 of Flags); 0 = no task binding

	Value       string
	Valid       bool
	ValueParsed bool // true after first successful parse

	Parent   *symbol
	Children map[string]*symbol

	// The session's logger, stamped on as the symbol enters the cache; nil falls back to the
	// package default. Carried here so parse/writeToNode honor WithLogger without a new parameter.
	logger *slog.Logger

	// inferenceWarned latches the "inferring base type from size" warning, a static property of the
	// symbol, so it fires once per symbol, not per poll.
	inferenceWarned bool

	// baseTypeWarned latches the "base type unresolvable" warning from SymbolView.BaseTypeName,
	// which a consumer may call once per sample.
	baseTypeWarned bool
}

// warnInferenceOnce logs the inference warning once per symbol. Not atomic: callers hold
// cache.lock; without it a race would only duplicate the warning.
func (s *symbol) warnInferenceOnce(msg string, args ...any) {
	if s.inferenceWarned {
		return
	}
	s.inferenceWarned = true
	logCode(context.Background(), s.log(), slog.LevelWarn, CodeSymbolBaseTypeUnresolved, nil, msg, args...)
}

// logOr returns lg, or the package default when it is nil (test fixtures, or a parse that
// runs before a session owns the result).
func logOr(lg *slog.Logger) *slog.Logger {
	if lg == nil {
		return getDefaultLogger()
	}
	return lg
}

// connLogger returns the session's logger, or the package default for a nil or detached
// session.
func connLogger(conn *Session) *slog.Logger {
	if conn == nil || conn.logger == nil {
		return getDefaultLogger()
	}
	return conn.logger
}

// log returns the logger records about this view belong on.
func (v SymbolView) log() *slog.Logger { return connLogger(v.conn) }

// log returns the logger records about this symbol belong on: the session's if
// the symbol came from one, the package default otherwise.
func (s *symbol) log() *slog.Logger {
	if s == nil || s.logger == nil {
		return getDefaultLogger()
	}
	return s.logger
}

// stampLogger attaches lg to a symbol and its subtree, so parse/serialize records reach the
// caller's logger. Depth-bounded like collectSubtreeDepth: a malformed response can form a cycle.
func stampLogger(s *symbol, lg *slog.Logger, depth int) {
	if s == nil || lg == nil || depth >= collectSubtreeMaxDepth {
		return
	}
	s.logger = lg
	for _, child := range s.Children {
		stampLogger(child, lg, depth+1)
	}
}

// stampLoggerOnAll stamps a whole symbol map, for the bulk cache swaps.
func stampLoggerOnAll(symbols map[string]*symbol, lg *slog.Logger) {
	for _, s := range symbols {
		stampLogger(s, lg, 0)
	}
}

// SymbolView is a read-only snapshot of a symbol's metadata and cached value, taken under
// cache.lock; it goes stale after a concurrent reload (call GetSymbol again or subscribe).
// IsValid() is false for the zero value. Children() and ChildrenWalk() release the lock before
// calling the iterator, so any Session method is safe inside a walk.
type SymbolView struct {
	Name        string
	FullName    string
	DataType    string
	Comment     string
	Handle      uint32
	Group       uint32
	Offset      uint32
	Length      uint32
	BaseType    ADSDataType // protocol ADST_ code; see adsTypeToString
	Flags       SymbolFlag
	ContextMask uint8 // PLC task context (bits 8-11 of Flags); 0 = no task binding
	Parsed      bool  // true if Value has been parsed at least once at snapshot time
	IsRoot      bool  // true if this symbol has no parent (top-level program/global var)
	Value       string

	conn *Session
}

// IsValid reports whether the view is backed by a live connection. Zero-value
// SymbolView returns false; views obtained from GetSymbol/ListSymbols return
// true (until the connection is closed).
func (v SymbolView) IsValid() bool { return v.conn != nil && v.FullName != "" }

// BaseTypeName returns the IEC 61131-3 primitive underlying this symbol. Resolved from the
// protocol ADST_ code, else the datatype table, else size (1- and 2-byte only; 4 and 8 are
// REAL/LREAL ambiguous). Returns "" when none resolve and warns once per symbol; it never
// fetches the table, since a getter has no ctx for I/O.
func (v SymbolView) BaseTypeName() string {
	// parse() switches on the declared name first, so it wins: TC3 stamps DT
	// with the ADST_ code for its storage type and still parses a timestamp.
	if slices.Contains(parseableTypes, v.DataType) {
		return v.DataType
	}
	if name := adsTypeToString(v.BaseType); name != "" {
		return name
	}
	if v.conn != nil {
		v.conn.cache.lock.Lock()
		dts := v.conn.cache.datatypes
		v.conn.cache.lock.Unlock()
		if dts != nil {
			if dt, ok := dts[v.DataType]; ok {
				if name := dt.DataType; name != "" {
					return name
				}
			}
		}
	}
	if inferred := inferBaseType(v.Length, v.BaseType); inferred != "" {
		return inferred
	}
	// Unresolvable: warn once, naming the remedy. Deliberately no datatype fetch -- the caller may
	// have declined that upload, and this getter has no context for I/O.
	v.warnUnresolvedBaseType()
	return ""
}

// warnUnresolvedBaseType reports an unresolvable base type once per symbol.
func (v SymbolView) warnUnresolvedBaseType() {
	if v.conn == nil {
		return
	}
	v.conn.warnUnresolvedBaseType(v.FullName)
}

// warnUnresolvedBaseType warns once per symbol that the base type needs the datatype table. The
// latch lives on the cached *symbol (a SymbolView is a copy); logged after unlock.
func (sess *Session) warnUnresolvedBaseType(symbolName string) {
	sess.cache.lock.Lock()
	sym, ok := sess.cache.symbols[symbolKey(symbolName)]
	if !ok || sym.baseTypeWarned {
		sess.cache.lock.Unlock()
		return
	}
	// Re-derive resolvability under the lock: the datatype table may have been
	// loaded since whatever prompted this call.
	dataType, baseType, length := sym.DataType, sym.BaseType, sym.Length
	_, inTable := sess.cache.datatypes[dataType]
	sess.cache.lock.Unlock()

	if adsTypeToString(baseType) != "" || inTable || inferBaseType(length, baseType) != "" ||
		slices.Contains(parseableTypes, dataType) {
		return
	}

	sess.cache.lock.Lock()
	if sym.baseTypeWarned {
		sess.cache.lock.Unlock()
		return
	}
	sym.baseTypeWarned = true
	sess.cache.lock.Unlock()

	logCode(context.Background(), sess.logger, slog.LevelWarn, CodeSymbolBaseTypeUnresolved, nil, "cannot resolve the base type of a user-defined type; no datatype table is loaded", "symbol", symbolName, "dataType", dataType, "size", length, "detail", "4- and 8-byte widths are ambiguous (DINT/REAL, LINT/LREAL share them), so they cannot be inferred from size", "hint", "call LoadSymbols (or LoadDataTypes) to load the datatype table; without it this symbol's value is delivered as an unconverted string")
}

// GetJSON serializes the cached value: nested JSON walked from the children
// subtree for composites, a single literal for primitives. Returns "" for a
// detached view or a symbol no longer in the cache. Takes cache.lock briefly;
// safe from any goroutine.
func (v SymbolView) GetJSON() string {
	if v.conn == nil {
		return ""
	}
	v.conn.cache.lock.Lock()
	sym := v.conn.cache.symbols[symbolKey(v.FullName)]
	if sym == nil {
		v.conn.cache.lock.Unlock()
		return ""
	}
	// parseTree reads Children + Value under cache.lock; json.Marshal runs outside it so large
	// struct/array marshaling does not block notification handling.
	data := sym.parseTree()
	name := sym.Name
	v.conn.cache.lock.Unlock()

	jsonData, err := json.Marshal(data)
	if err != nil {
		logCode(context.Background(), v.log(), slog.LevelWarn, CodeValueMarshalFailed, err, "GetJSON marshal error", "symbol", name)
		return ""
	}
	return string(jsonData)
}

// Children returns SymbolViews for struct/array members, snapshotted under cache.lock once per
// call. Returns nil for scalars and symbols whose subtree full discovery has not populated. The
// map is freshly allocated, so callers can mutate it. No lock is held while the caller uses it.
func (v SymbolView) Children() map[string]SymbolView {
	if v.conn == nil {
		return nil
	}
	v.conn.cache.lock.Lock()
	s := v.conn.cache.symbols[symbolKey(v.FullName)]
	if s == nil || len(s.Children) == 0 {
		v.conn.cache.lock.Unlock()
		return nil
	}
	out := make(map[string]SymbolView, len(s.Children))
	for k, c := range s.Children {
		if c == nil {
			continue
		}
		out[k] = c.view(v.conn)
	}
	v.conn.cache.lock.Unlock()
	return out
}

// ChildrenWalk visits every symbol in the subtree depth-first, stopping early if fn returns false.
// The subtree is snapshotted under cache.lock, then fn runs with no lock held, so it may call any
// Session method.
func (v SymbolView) ChildrenWalk(fn func(SymbolView) bool) {
	if v.conn == nil || fn == nil {
		return
	}
	v.conn.cache.lock.Lock()
	root := v.conn.cache.symbols[symbolKey(v.FullName)]
	if root == nil {
		v.conn.cache.lock.Unlock()
		return
	}
	// Snapshot under cache.lock, release BEFORE calling fn: lock ordering forbids holding
	// cache.lock across user callbacks.
	var snapshots []SymbolView
	collectSubtree(root, v.conn, &snapshots)
	v.conn.cache.lock.Unlock()
	for _, view := range snapshots {
		if !fn(view) {
			return
		}
	}
}

// collectSubtreeMaxDepth caps recursion as defense against a malformed Children cycle; real
// nesting is a few dozen levels.
const collectSubtreeMaxDepth = 256

func collectSubtree(s *symbol, conn *Session, out *[]SymbolView) {
	collectSubtreeDepth(s, conn, out, 0)
}

func collectSubtreeDepth(s *symbol, conn *Session, out *[]SymbolView, depth int) {
	if depth >= collectSubtreeMaxDepth {
		logCode(context.Background(), connLogger(conn), slog.LevelError, CodeSymbolTypeCycle, nil, "collectSubtree hit depth cap; possible Children cycle or malformed symbol tree", "symbol", s.FullName, "max_depth", collectSubtreeMaxDepth)
		return
	}
	for _, c := range s.Children {
		if c == nil {
			continue
		}
		*out = append(*out, c.view(conn))
		collectSubtreeDepth(c, conn, out, depth+1)
	}
}

// view builds a SymbolView for s. Caller must hold cache.lock so the
// snapshot of metadata + value is internally consistent. O(1).
func (s *symbol) view(conn *Session) SymbolView {
	return SymbolView{
		Name:        s.Name,
		FullName:    s.FullName,
		DataType:    s.DataType,
		Comment:     s.Comment,
		Handle:      s.Handle,
		Group:       s.Group,
		Offset:      s.Offset,
		Length:      s.Length,
		BaseType:    s.BaseType,
		Flags:       s.Flags,
		ContextMask: s.ContextMask,
		Parsed:      s.Valid,
		IsRoot:      s.Parent == nil,
		Value:       s.Value,
		conn:        conn,
	}
}

func parseUploadSymbolInfoSymbols(data []byte, datatypes map[string]SymbolUploadDataType, lg *slog.Logger) (symbols map[string]*symbol, err error) {
	symbols = map[string]*symbol{}
	buff := bytes.NewBuffer(data)

	for buff.Len() > 0 {
		begBuff := buff.Len()
		result := symbolEntry{}
		if err := binary.Read(buff, binary.LittleEndian, &result); err != nil {
			return nil, fmt.Errorf("reading symbol entry: %w", err)
		}

		name := make([]byte, result.NameLength)
		dt := make([]byte, result.TypeLength)
		comment := make([]byte, result.CommentLength)
		if err := binary.Read(buff, binary.LittleEndian, name); err != nil {
			return nil, fmt.Errorf("reading symbol name: %w", err)
		}
		buff.Next(1)
		if err := binary.Read(buff, binary.LittleEndian, dt); err != nil {
			return nil, fmt.Errorf("reading symbol type: %w", err)
		}
		buff.Next(1)
		if err := binary.Read(buff, binary.LittleEndian, comment); err != nil {
			return nil, fmt.Errorf("reading symbol comment: %w", err)
		}
		buff.Next(1)
		item := symbolUploadSymbol{}
		item.Name = cString(name)
		item.DataType = normalizeStringDataType(cString(dt))
		item.Comment = cString(comment)
		item.SymbolEntry = result
		endBuff := buff.Len()
		symbol := addSymbol(item, datatypes, lg)

		symbols[symbolKey(item.Name)] = symbol
		addChildren(symbol, symbols)

		skip := int(item.SymbolEntry.EntryLength) - (begBuff - endBuff)
		if skip < 0 {
			return nil, newError(CodeSymbolDatatypeDecodeFailed, "", fmt.Errorf("symbol %q: EntryLength %d < %d bytes consumed",
				item.Name, item.SymbolEntry.EntryLength, begBuff-endBuff))
		}
		if skip > 0 {
			buff.Next(skip)
		}
	}
	return
}

func addChildren(s *symbol, symbols map[string]*symbol) {
	for _, child := range s.Children {
		if _, ok := symbols[symbolKey(child.FullName)]; !ok {
			symbols[symbolKey(child.FullName)] = child
			addChildren(child, symbols)
		}
	}
}

func addSymbol(uploadSym symbolUploadSymbol, datatypes map[string]SymbolUploadDataType, lg *slog.Logger) *symbol {
	flags := SymbolFlag(uploadSym.SymbolEntry.Flags)
	sym := &symbol{
		Name:           uploadSym.Name,
		LastUpdateTime: time.Now(),
		FullName:       uploadSym.Name,
		DataType:       uploadSym.DataType,
		Comment:        uploadSym.Comment,
		Length:         uploadSym.SymbolEntry.Size,
		BaseType:       ADSDataType(uploadSym.SymbolEntry.DataType),
		Group:          uploadSym.SymbolEntry.IGroup,
		Offset:         uploadSym.SymbolEntry.IOffs,
		Flags:          flags,
		ContextMask:    flags.ContextMask(),
	}

	dt, ok := datatypes[uploadSym.DataType]
	if ok {
		sym.Children = dt.addOffset(sym, datatypes, sym.Group, lg)
	}

	return sym
}

// addOffsetMaxDepth caps datatype tree expansion against a malformed self-cycle (forbidden by
// IEC 61131-3 but not enforced over the wire).
const addOffsetMaxDepth = 256

func (data *SymbolUploadDataType) addOffset(parent *symbol, datatypes map[string]SymbolUploadDataType, group uint32, lg *slog.Logger) (children map[string]*symbol) {
	return data.addOffsetDepth(parent, datatypes, group, 0, lg)
}

func (data *SymbolUploadDataType) addOffsetDepth(parent *symbol, datatypes map[string]SymbolUploadDataType, group uint32, depth int, lg *slog.Logger) (children map[string]*symbol) {
	children = map[string]*symbol{}
	if depth >= addOffsetMaxDepth {
		logCode(context.Background(), logOr(lg), slog.LevelError, CodeSymbolTypeCycle, nil, "addOffset hit depth cap; possible datatype self-cycle in PLC response", "parent", parent.FullName, "datatype", data.DataType, "max_depth", addOffsetMaxDepth)
		return
	}

	for key, segment := range data.Children {
		var path string
		if len(segment.Name) == 0 {
			continue
		}
		if segment.Name[0:1] != "[" {
			path = fmt.Sprint(parent.FullName, ".", segment.Name)
		} else {
			path = fmt.Sprint(parent.FullName, segment.Name)
		}

		child := symbol{
			// Children built here bypass the ingest stamping, and rebuildSymbolChildren re-runs this path;
			// stamp the logger so their warnings reach the session's handler.
			logger:         lg,
			Name:           segment.Name,
			LastUpdateTime: time.Now(),
			FullName:       path,
			DataType:       segment.DataType,
			Comment:        segment.Comment,
			Length:         segment.DatatypeEntry.Size,
			// Left at ADSTVoid, a member resolved by guess instead: BOOL became
			// BYTE on TC3, SINT on TC2. Composites still report ADSTBigType.
			BaseType: ADSDataType(segment.DatatypeEntry.DataType),
			// Update with area and offset
			Group:  group,
			Offset: segment.DatatypeEntry.Offs,
			Parent: parent,
		}

		// Skip enum types: their children are constants, and they parse as their base type (e.g. INT).
		if dt, ok := datatypes[segment.DataType]; ok && !isEnumDataType(&dt) {
			child.Children = dt.addOffsetDepth(&child, datatypes, child.Group, depth+1, lg)
		}

		children[key] = &child
	}

	return
}

// isEnumDataType reports whether dt is an enum: parseable base type, children (constants) and
// ArrayDim == 0; arrays of parseable types also have children but ArrayDim > 0.
func isEnumDataType(dt *SymbolUploadDataType) bool {
	return len(dt.Children) > 0 &&
		dt.DatatypeEntry.ArrayDim == 0 &&
		slices.Contains(parseableTypes, dt.DataType)
}

func parseUploadSymbolInfoDataTypes(data []byte, lg *slog.Logger) (datatypes map[string]SymbolUploadDataType, err error) {
	buff := bytes.NewBuffer(data)
	datatypes = make(map[string]SymbolUploadDataType)
	for buff.Len() > 0 {
		header, err := decodeSymbolUploadDataType(buff, "", lg)
		if err != nil {
			return nil, fmt.Errorf("parsing datatype entry: %w", err)
		}
		datatypes[header.Name] = header
	}
	return
}

func decodeSymbolUploadDataType(data *bytes.Buffer, parent string, lg *slog.Logger) (header SymbolUploadDataType, err error) {
	result := datatypeEntry{}
	header = SymbolUploadDataType{}

	totalSize := data.Len()

	if totalSize < 48 {
		err = newError(CodeSymbolDatatypeDecodeFailed, "", fmt.Errorf("%q: entry under 48 bytes", parent))
		logCode(context.Background(), logOr(lg), slog.LevelError, CodeSymbolDatatypeDecodeFailed, err, "error during binary read", hexAttr("data", data.Bytes()))
		return
	}

	err = binary.Read(data, binary.LittleEndian, &result)
	if err != nil {
		logCode(context.Background(), logOr(lg), slog.LevelError, CodeSymbolDatatypeDecodeFailed, err, "error during binary read")
		return
	}
	name := make([]byte, result.NameLength)
	dt := make([]byte, result.TypeLength)
	comment := make([]byte, result.CommentLength)

	err = binary.Read(data, binary.LittleEndian, name)
	if err != nil {
		logCode(context.Background(), logOr(lg), slog.LevelError, CodeSymbolDatatypeDecodeFailed, err, "error during binary read")
		return
	}
	data.Next(1)
	err = binary.Read(data, binary.LittleEndian, dt)
	if err != nil {
		logCode(context.Background(), logOr(lg), slog.LevelError, CodeSymbolDatatypeDecodeFailed, err, "error during binary read")
		return
	}
	data.Next(1)
	err = binary.Read(data, binary.LittleEndian, comment)
	if err != nil {
		logCode(context.Background(), logOr(lg), slog.LevelError, CodeSymbolDatatypeDecodeFailed, err, "error during binary read")
		return
	}
	data.Next(1)

	header.Name = cString(name)
	header.DataType = cString(dt)
	header.Comment = cString(comment)

	header.DatatypeEntry = result

	header.DataType = normalizeStringDataType(header.DataType)

	childLen := int(result.EntryLength) - (totalSize - data.Len())
	if childLen <= 0 {
		return
	}
	if childLen > data.Len() {
		return header, newError(CodeSymbolDatatypeDecodeFailed, "", fmt.Errorf("%q: childLen %d exceeds remaining %d bytes", header.Name, childLen, data.Len()))
	}

	childData := make([]byte, childLen)
	n, err := data.Read(childData)
	if err != nil {
		return header, fmt.Errorf("reading children of %s (got %d of %d bytes): %w", header.Name, n, childLen, err)
	}

	buff := bytes.NewBuffer(childData)
	if header.Children == nil {
		header.Children = map[string]*SymbolUploadDataType{}
	}
	if header.DatatypeEntry.ArrayDim > 0 {
		// Children is an array
		var arrayInfo datatypeArrayInfo
		arrayLevels := []datatypeArrayInfo{}

		for i := 0; i < int(header.DatatypeEntry.ArrayDim); i++ {
			err = binary.Read(buff, binary.LittleEndian, &arrayInfo)
			if err != nil {
				return header, fmt.Errorf("reading array info for %s: %w", header.Name, err)
			}
			arrayLevels = append(arrayLevels, arrayInfo)
		}
		header.Children = makeArrayChildren(arrayLevels, header.DataType, header.DatatypeEntry.Size, lg)
	} else {
		// Children is standard variables
		for j := 0; j < int(result.SubItems); j++ {
			child, err := decodeSymbolUploadDataType(buff, header.Name, lg)
			if err != nil {
				return header, fmt.Errorf("reading subitem %d of %s: %w", j, header.Name, err)
			}
			header.Children[child.Name] = &child
		}
	}

	return
}

// maxArrayElements caps an array's element count over all dimensions, so a
// malformed datatype answer cannot allocate a huge map.
const maxArrayElements = 1_000_000

func makeArrayChildren(levels []datatypeArrayInfo, dt string, size uint32, lg *slog.Logger) (children map[string]*SymbolUploadDataType) {
	children = map[string]*SymbolUploadDataType{}
	if len(levels) < 1 {
		return
	}
	// One flat level for all dimensions, named as the PLC names elements
	// ([i,j]) and laid out with the last index fastest.
	lbounds := make([]int64, len(levels))
	total := uint64(1)
	for d, level := range levels {
		if level.Elements == 0 {
			return
		}
		// The lower bound is a DINT on the wire: ARRAY[-9..9] arrives as 0xFFFFFFF7.
		lbounds[d] = int64(int32(level.LBound))
		if lbounds[d]+int64(level.Elements)-1 > math.MaxInt32 {
			logCode(context.Background(), logOr(lg), slog.LevelError, CodeSymbolArrayInvalid, nil, "makeArrayChildren: LBound + Elements overflows DINT, refusing", "lbound", lbounds[d], "elements", level.Elements, "datatype", dt)
			return
		}
		total *= uint64(level.Elements)
		if total > maxArrayElements {
			logCode(context.Background(), logOr(lg), slog.LevelError, CodeSymbolArrayInvalid, nil, "makeArrayChildren: array Elements exceeds sanity cap, refusing to allocate", "declared_elements", total, "cap", maxArrayElements, "datatype", dt)
			return
		}
	}

	elemSize := size / uint32(total)
	if size%uint32(total) != 0 {
		logCode(context.Background(), logOr(lg), slog.LevelError, CodeSymbolArrayInvalid, nil, "makeArrayChildren: array size is not a whole number of elements, offsets may be wrong", "size", size, "elements", total, "datatype", dt)
	}
	idx := slices.Clone(lbounds)
	parts := make([]string, len(idx))
	for n := range total {
		for d, i := range idx {
			parts[d] = strconv.FormatInt(i, 10)
		}
		name := "[" + strings.Join(parts, ",") + "]"
		child := SymbolUploadDataType{Name: name, DataType: dt}
		child.DatatypeEntry.Offs = uint32(n) * elemSize
		child.DatatypeEntry.Size = elemSize
		children[name] = &child
		for d := len(idx) - 1; d >= 0; d-- {
			idx[d]++
			if idx[d] < lbounds[d]+int64(levels[d].Elements) {
				break
			}
			idx[d] = lbounds[d]
		}
	}
	return
}

// getJSON returns the symbol's current value serialized as JSON.
// Internal API — public access via SymbolView.GetJSON.
func (s *symbol) getJSON() string {
	data := s.parseTree()
	jsonData, err := json.Marshal(data)
	if err != nil {
		logCode(context.Background(), s.log(), slog.LevelWarn, CodeValueMarshalFailed, err, "getJSON marshal error", "symbol", s.Name)
		return ""
	}
	return string(jsonData)
}

var stringsList = map[string]struct{}{"STRING": {}, "WSTRING": {}, "TIME": {}, "TOD": {}, "TIME_OF_DAY": {}, "DATE": {}, "DT": {}, "DATE_AND_TIME": {}}

// signedIntTypes / unsignedIntTypes / floatTypes are the base types parse writes into s.Value as
// decimal strings; parseTree keeps LINT/ULINT exact instead of rounding through float64.
var (
	signedIntTypes = map[string]struct{}{
		"SINT": {}, "INT": {}, "DINT": {}, "LINT": {},
	}
	unsignedIntTypes = map[string]struct{}{
		"USINT": {}, "UINT": {}, "UDINT": {}, "ULINT": {},
		"BYTE": {}, "WORD": {}, "DWORD": {}, "LWORD": {},
	}
	floatTypes = map[string]struct{}{
		"REAL": {}, "LREAL": {},
	}
)

// parseTree returns a JSON-marshallable interface for the symbol subtree.
// Internal API — public access via SymbolView.GetJSON.
func (s *symbol) parseTree() (rData interface{}) {
	if len(s.Children) == 0 {
		switch {
		case s.DataType == "BOOL":
			v, err := strconv.ParseBool(s.Value)
			if err != nil {
				logCode(context.Background(), s.log(), slog.LevelWarn, CodeValueUnparsable, err, "parseTree: invalid BOOL value, defaulting to false", "symbol", s.Name, "value", s.Value)
			}
			rData = v
		case isInSet(s.DataType, stringsList):
			rData = s.Value
		case isInSet(s.DataType, signedIntTypes):
			v, err := strconv.ParseInt(s.Value, 10, 64)
			if err != nil {
				logCode(context.Background(), s.log(), slog.LevelWarn, CodeValueUnparsable, err, "parseTree: invalid signed integer value, defaulting to 0", "symbol", s.Name, "dataType", s.DataType, "value", s.Value)
			}
			rData = v
		case isInSet(s.DataType, unsignedIntTypes):
			v, err := strconv.ParseUint(s.Value, 10, 64)
			if err != nil {
				logCode(context.Background(), s.log(), slog.LevelWarn, CodeValueUnparsable, err, "parseTree: invalid unsigned integer value, defaulting to 0", "symbol", s.Name, "dataType", s.DataType, "value", s.Value)
			}
			rData = v
		case isInSet(s.DataType, floatTypes):
			v, err := strconv.ParseFloat(s.Value, 64)
			if err != nil {
				logCode(context.Background(), s.log(), slog.LevelWarn, CodeValueUnparsable, err, "parseTree: invalid float value, defaulting to 0", "symbol", s.Name, "dataType", s.DataType, "value", s.Value)
			}
			rData = v
		default:
			// Unknown/user-defined scalar (enum alias, TIME-derived, pointer, REFERENCE TO): fall back to
			// float64 via ParseFloat.
			v, err := strconv.ParseFloat(s.Value, 64)
			if err != nil {
				logCode(context.Background(), s.log(), slog.LevelWarn, CodeValueUnparsable, err, "parseTree: invalid numeric value, defaulting to 0", "symbol", s.Name, "dataType", s.DataType, "value", s.Value)
			}
			rData = v
		}
	} else {
		localMap := make(map[string]interface{})
		for _, child := range s.Children {
			localMap[jsonKey(child.Name)] = child.parseTree()
		}
		rData = localMap
	}
	return
}

// jsonKey is a member's key in the JSON value: array indices keep literal quotes.
func jsonKey(name string) string {
	key := strings.ReplaceAll(name, "[", `"[`)
	return strings.ReplaceAll(key, "]", `]"`)
}

func isInSet(s string, set map[string]struct{}) bool {
	_, ok := set[s]
	return ok
}
