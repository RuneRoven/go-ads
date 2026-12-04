package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
)

func (s *symbol) parse(ctx context.Context, data []byte, offset int, datatypes map[string]SymbolUploadDataType) (string, error) {
	start := offset
	// Reject oversized s.Length before arithmetic: uint32 to int wraps on 32-bit Go and a huge Length
	// goes negative, bypassing the bounds guard. Compare in uint64 space.
	if uint64(s.Length) > uint64(len(data)) {
		return "", fmt.Errorf("parse %s: s.Length %d exceeds data buffer size %d", s.DataType, s.Length, len(data))
	}
	stop := min(start+int(s.Length), len(data))
	if len(s.Children) > 0 {
		for _, value := range s.Children {
			if _, err := value.parse(ctx, data[offset:stop], int(value.Offset), datatypes); err != nil {
				return "", fmt.Errorf("parsing child %q: %w", value.Name, err)
			}
		}
		s.updateValue(s.getJSON(ctx))
		return s.Value, nil
	}
	if start+int(s.Length) > len(data) {
		return "", fmt.Errorf("data too short for %s at offset %d: need %d bytes, got %d", s.DataType, start, s.Length, len(data)-start)
	}
	newValue, known, err := decodePrimitive(s.DataType, data[start:stop])
	if err != nil {
		return "", err
	}
	if !known {
		return s.parseAlias(ctx, data, offset, datatypes)
	}
	s.updateValue(newValue)
	return s.Value, nil
}

// parseAlias parses a type that is not a primitive: through the datatype
// table, then the PLC's base type, then the size.
func (s *symbol) parseAlias(ctx context.Context, data []byte, offset int, datatypes map[string]SymbolUploadDataType) (string, error) {
	resolved := ""
	if dt, ok := datatypes[s.DataType]; ok && slices.Contains(parseableTypes, dt.DataType) {
		resolved = dt.DataType
	}
	if base := adsTypeToString(s.BaseType); resolved == "" && base != "" {
		// An array reports its element's ADST_ code with the whole array's Length, so BaseType alone
		// reads 40 bytes as a DINT; children link only if the datatype table resolves it.
		if w := adsTypeWidth(s.BaseType); w > 0 && w != s.Length {
			return "", fmt.Errorf("cannot parse %s: %d bytes, but its base type %s is %d bytes — "+
				"this looks like an array or struct, which needs the datatype table; call LoadSymbols()",
				s.DataType, s.Length, base, w)
		}
		resolved = base
	}
	if resolved == "" {
		// Infer from size when there is no ADST_ code (BaseType=0 or BIGTYPE); 1/2 bytes only.
		resolved = inferBaseType(s.Length, s.BaseType)
		if resolved == "" {
			return "", fmt.Errorf("unknown format cannot parse: %s", s.DataType)
		}
		s.warnInferenceOnce(ctx, "symbol", s.DataType, "size", s.Length, "baseType", s.BaseType, "inferred", resolved)
	}
	cp := *s
	cp.DataType = resolved
	val, err := cp.parse(ctx, data, offset, nil)
	if err != nil {
		return "", err
	}
	s.updateValue(val)
	return s.Value, nil
}

// primitiveWidths are the fixed byte counts of the primitive types; strings have none.
var primitiveWidths = map[string]int{
	"BOOL": 1, "BYTE": 1, "USINT": 1, "SINT": 1,
	"UINT": 2, "WORD": 2, "UINT16": 2, "INT": 2, "INT16": 2,
	"UDINT": 4, "DWORD": 4, "DINT": 4, "REAL": 4, "TIME": 4, "TOD": 4, "TIME_OF_DAY": 4,
	"DATE": 4, "DT": 4, "DATE_AND_TIME": 4,
	"LREAL": 8, "LINT": 8, "ULINT": 8, "LWORD": 8,
}

// sizeNames are the type names a size error reports, as it always has.
var sizeNames = map[string]string{
	"USINT": "BYTE", "UINT": "WORD", "UINT16": "WORD", "UDINT": "DWORD", "INT16": "INT",
	"LWORD": "ULINT", "TIME_OF_DAY": "TOD", "DATE_AND_TIME": "DT",
}

// decodePrimitive renders raw as the primitive type dt; known is false for a
// type that is not one.
func decodePrimitive(dt string, raw []byte) (string, bool, error) {
	if want, fixed := primitiveWidths[dt]; fixed && len(raw) != want {
		name := dt
		if n, ok := sizeNames[dt]; ok {
			name = n
		}
		return "", true, sizeErr(name, len(raw), want)
	}
	switch dt {
	case "BOOL":
		return strconv.FormatBool(raw[0] > 0), true, nil
	case "BYTE", "USINT":
		return strconv.FormatUint(uint64(raw[0]), 10), true, nil
	case "SINT":
		return strconv.FormatInt(int64(int8(raw[0])), 10), true, nil
	case "UINT", "WORD", "UINT16":
		return strconv.FormatUint(uint64(binary.LittleEndian.Uint16(raw)), 10), true, nil
	case "UDINT", "DWORD":
		return strconv.FormatUint(uint64(binary.LittleEndian.Uint32(raw)), 10), true, nil
	case "INT", "INT16":
		return strconv.FormatInt(int64(int16(binary.LittleEndian.Uint16(raw))), 10), true, nil
	case "DINT":
		return strconv.FormatInt(int64(int32(binary.LittleEndian.Uint32(raw))), 10), true, nil
	case "REAL":
		return strconv.FormatFloat(float64(math.Float32frombits(binary.LittleEndian.Uint32(raw))), 'f', -1, 32), true, nil
	case "LREAL":
		return strconv.FormatFloat(math.Float64frombits(binary.LittleEndian.Uint64(raw)), 'f', -1, 64), true, nil
	case "LINT":
		return strconv.FormatInt(int64(binary.LittleEndian.Uint64(raw)), 10), true, nil
	case "ULINT", "LWORD":
		return strconv.FormatUint(binary.LittleEndian.Uint64(raw), 10), true, nil
	case "STRING":
		if idx := bytes.IndexByte(raw, 0); idx >= 0 {
			raw = raw[:idx]
		}
		return string(raw), true, nil
	case "WSTRING":
		return decodeWString(raw), true, nil
	case "TIME", "TOD", "TIME_OF_DAY", "DATE", "DT", "DATE_AND_TIME":
		return decodeTimeType(dt, binary.LittleEndian.Uint32(raw)), true, nil
	default:
		return "", false, nil
	}
}

// decodeWString reads UTF-16LE up to the first 0x0000 on a 2-byte boundary.
func decodeWString(raw []byte) string {
	n := len(raw) &^ 1
	for i := 0; i+1 < len(raw); i += 2 {
		if raw[i] == 0 && raw[i+1] == 0 {
			n = i
			break
		}
	}
	runes := make([]uint16, n/2)
	for i := 0; i < n; i += 2 {
		runes[i/2] = binary.LittleEndian.Uint16(raw[i:])
	}
	return string(utf16.Decode(runes))
}

// decodeTimeType renders the 4-byte time types: TIME and TOD count
// milliseconds, DATE and DT seconds since 1970.
func decodeTimeType(dt string, v uint32) string {
	ms := time.Unix(0, int64(uint64(v)*uint64(time.Millisecond))).UTC().Truncate(time.Millisecond)
	secs := time.Unix(int64(v), 0).UTC()
	switch dt {
	case "TIME":
		return ms.Format("15:04:05.999999999")
	case "TOD", "TIME_OF_DAY":
		return ms.Format("15:04")
	case "DATE":
		return secs.Format("2006-01-02")
	default:
		return secs.Truncate(time.Millisecond).Format("2006-01-02 15:04:05")
	}
}

// updateValue stores a freshly decoded value. It always stores: the data came
// off the wire, so it is the current value.
func (s *symbol) updateValue(newValue string) {
	s.LastUpdateTime = time.Now()
	s.Value = newValue
	s.Valid = true
	s.ValueParsed = true
}

var parseableTypes = []string{
	"BOOL",
	"BYTE",
	"USINT",
	"UINT",
	"UINT16",
	"WORD",
	"UDINT",
	"DWORD",
	"SINT",
	"INT",
	"INT16",
	"DINT",
	"REAL",
	"LREAL",
	"STRING",
	"WSTRING",
	"TIME",
	"TOD",
	"TIME_OF_DAY",
	"DATE",
	"DT",
	"DATE_AND_TIME",
	"LINT",
	"ULINT",
	"LWORD",
}

// inferBaseType guesses a base type from byte size, the last resort. Only 1- and 2-byte widths,
// which have no IEEE-754 form; at 4 and 8 (DINT/REAL, LINT/LREAL) a guess corrupts, so "" returns.
func inferBaseType(size uint32, baseType ADSDataType) string {
	_ = baseType // reserved for future width+type tightening; see godoc above.
	switch size {
	case 1:
		return "SINT"
	case 2:
		return "INT"
	default:
		// 4 and 8 omitted: DINT/REAL and LINT/LREAL share widths and need the datatype table.
		return ""
	}
}

func (s *symbol) writeToNode(ctx context.Context, value string, datatypes map[string]SymbolUploadDataType) ([]byte, error) {
	if len(s.Children) > 0 {
		return s.writeStruct(ctx, value, datatypes)
	}
	dt, err := s.writeType(ctx, datatypes)
	if err != nil {
		return nil, err
	}
	switch dt {
	case "STRING":
		return s.encodeString(value)
	case "WSTRING":
		return s.encodeWString(value)
	default:
	}
	out, known, err := encodePrimitive(dt, value)
	if err != nil {
		return nil, err
	}
	if !known {
		return nil, fmt.Errorf("datatype %q write is not implemented yet", s.DataType)
	}
	return out, nil
}

// writeStruct encodes a JSON object member by member. The whole struct is
// written, so every member must be given and every key must name one.
func (s *symbol) writeStruct(ctx context.Context, value string, datatypes map[string]SymbolUploadDataType) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(value), &fields); err != nil {
		return nil, fmt.Errorf("struct write requires JSON input: %w", err)
	}
	if err := s.checkMembers(fields); err != nil {
		return nil, err
	}
	buf := make([]byte, s.Length)
	for name, child := range s.Children {
		raw, ok := fields[name]
		if !ok {
			raw = fields[jsonKey(name)]
		}
		// JSON strings are written unquoted (hello); numbers and bools as raw text (42, true)
		childValue := string(raw)
		if len(raw) > 0 && raw[0] == '"' {
			if err := json.Unmarshal(raw, &childValue); err != nil {
				return nil, fmt.Errorf("field %q: invalid JSON string: %w", name, err)
			}
		}
		childBytes, err := child.writeToNode(ctx, childValue, datatypes)
		if err != nil {
			return nil, fmt.Errorf("field %q: %w", name, err)
		}
		end64 := uint64(child.Offset) + uint64(child.Length)
		if end64 > uint64(len(buf)) {
			return nil, fmt.Errorf("field %q: offset+length %d exceeds struct size %d", name, end64, len(buf))
		}
		copy(buf[child.Offset:uint32(end64)], childBytes)
	}
	return buf, nil
}

// checkMembers refuses a struct write with a member left out (it would be set
// to 0 on the PLC) or a key that names no member.
func (s *symbol) checkMembers(fields map[string]json.RawMessage) error {
	var missing, unknown []string
	known := make(map[string]bool, 2*len(s.Children))
	for name := range s.Children {
		known[name], known[jsonKey(name)] = true, true
		_, plain := fields[name]
		_, keyed := fields[jsonKey(name)]
		if !plain && !keyed {
			missing = append(missing, name)
		}
	}
	for key := range fields {
		if !known[key] {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) > 0 {
		slices.Sort(unknown)
		return fmt.Errorf("write to %s: unknown member %s", s.FullName, strings.Join(unknown[:min(5, len(unknown))], ", "))
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		shown := missing[:min(5, len(missing))]
		return fmt.Errorf("write to %s needs every member, %d missing (%s); a partial write would set them to 0 on the PLC",
			s.FullName, len(missing), strings.Join(shown, ", "))
	}
	return nil
}

// writeType is the primitive type a write encodes as, resolved as parse does:
// datatype table, then the base type of matching width, then the size.
func (s *symbol) writeType(ctx context.Context, datatypes map[string]SymbolUploadDataType) (string, error) {
	if slices.Contains(parseableTypes, s.DataType) {
		return s.DataType, nil
	}
	if entry, ok := datatypes[s.DataType]; ok && slices.Contains(parseableTypes, entry.DataType) {
		return entry.DataType, nil
	}
	resolved := adsTypeToString(s.BaseType)
	if adsTypeWidth(s.BaseType) == s.Length && slices.Contains(parseableTypes, resolved) {
		return resolved, nil
	}
	inferred := inferBaseType(s.Length, s.BaseType)
	if inferred == "" {
		return "", fmt.Errorf("data type %q not parseable and size %d not inferable (only 1/2 byte sizes auto-inferred to avoid REAL/LREAL ambiguity); call LoadSymbols() first or use a known type", s.DataType, s.Length)
	}
	s.warnInferenceOnce(ctx, "symbol", s.DataType, "size", s.Length, "baseType", s.BaseType, "inferred", inferred)
	return inferred, nil
}

// encodePrimitive encodes value as the fixed-width type dt; known is false for
// a type that is not one.
func encodePrimitive(dt string, value string) ([]byte, bool, error) {
	var v any
	switch dt {
	case "BOOL":
		b, err := strconv.ParseBool(value)
		if err != nil {
			return nil, true, fmt.Errorf("%q: %w", value, err)
		}
		if b {
			return []byte{1}, true, nil
		}
		return []byte{0}, true, nil
	case "BYTE", "USINT", "UINT", "WORD", "UINT16", "UDINT", "DWORD", "ULINT", "LWORD":
		u, err := strconv.ParseUint(value, 10, 8*primitiveWidths[dt])
		if err != nil {
			return nil, true, fmt.Errorf("%q: %w", value, err)
		}
		v = sizedUint(u, primitiveWidths[dt])
	case "SINT", "INT", "INT16", "DINT", "LINT":
		i, err := strconv.ParseInt(value, 10, 8*primitiveWidths[dt])
		if err != nil {
			return nil, true, fmt.Errorf("%q: %w", value, err)
		}
		v = sizedInt(i, primitiveWidths[dt])
	case "REAL":
		f, err := strconv.ParseFloat(value, 32)
		if err != nil {
			return nil, true, fmt.Errorf("%q: %w", value, err)
		}
		v = math.Float32bits(float32(f))
	case "LREAL":
		f, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return nil, true, fmt.Errorf("%q: %w", value, err)
		}
		v = math.Float64bits(f)
	case "TIME", "TOD", "TIME_OF_DAY", "DATE", "DT", "DATE_AND_TIME":
		u, err := encodeTimeType(dt, value)
		if err != nil {
			return nil, true, err
		}
		v = u
	default:
		return nil, false, nil
	}
	buf := new(bytes.Buffer)
	if err := binary.Write(buf, binary.LittleEndian, v); err != nil {
		return nil, true, fmt.Errorf("binary.Write %s failed: %w", dt, err)
	}
	return buf.Bytes(), true, nil
}

// sizedUint narrows u to the unsigned type of width bytes, for binary.Write.
func sizedUint(u uint64, width int) any {
	switch width {
	case 1:
		return uint8(u)
	case 2:
		return uint16(u)
	case 4:
		return uint32(u)
	default:
		return u
	}
}

// sizedInt narrows i to the signed type of width bytes, for binary.Write.
func sizedInt(i int64, width int) any {
	switch width {
	case 1:
		return int8(i)
	case 2:
		return int16(i)
	case 4:
		return int32(i)
	default:
		return i
	}
}

// encodeTimeType is the inverse of decodeTimeType: milliseconds for TIME and
// TOD, seconds since 1970 for DATE and DT.
func encodeTimeType(dt string, value string) (uint32, error) {
	switch dt {
	case "TIME":
		t, err := time.Parse("15:04:05.999999999", value)
		if err != nil {
			t, err = time.Parse("15:04:05", value)
			if err != nil {
				return 0, fmt.Errorf("TIME: expected format 15:04:05 or 15:04:05.999999999: %w", err)
			}
		}
		target := time.Date(1970, 1, 1, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
		return uint32(target.UnixNano() / int64(time.Millisecond)), nil
	case "TOD", "TIME_OF_DAY":
		t, err := time.Parse("15:04", value)
		if err != nil {
			return 0, fmt.Errorf("TOD: expected format 15:04: %w", err)
		}
		target := time.Date(1970, 1, 1, t.Hour(), t.Minute(), 0, 0, time.UTC)
		return uint32(target.UnixNano() / int64(time.Millisecond)), nil
	case "DATE":
		t, err := time.Parse("2006-01-02", value)
		if err != nil {
			return 0, fmt.Errorf("DATE: expected format 2006-01-02: %w", err)
		}
		return uint32(time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).Unix()), nil
	default:
		t, err := time.Parse("2006-01-02 15:04:05", value)
		if err != nil {
			return 0, fmt.Errorf("DT: expected format 2006-01-02 15:04:05: %w", err)
		}
		return uint32(time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), 0, time.UTC).Unix()), nil
	}
}

// encodeString writes a NUL-terminated STRING into the symbol's full length;
// a longer value is cut to leave room for the terminator.
func (s *symbol) encodeString(value string) ([]byte, error) {
	if s.Length < 1 {
		return nil, fmt.Errorf("STRING write requires s.Length >= 1, got %d", s.Length)
	}
	out := make([]byte, s.Length)
	src := []byte(value)
	copy(out, src[:min(len(src), int(s.Length)-1)])
	return out, nil
}

// encodeWString writes UTF-16LE with a 2-byte terminator; a cut never leaves
// half a surrogate pair.
func (s *symbol) encodeWString(value string) ([]byte, error) {
	if s.Length < 2 {
		return nil, fmt.Errorf("WSTRING write requires s.Length >= 2, got %d", s.Length)
	}
	encoded := utf16.Encode([]rune(value))
	if maxChars := (int(s.Length) - 2) / 2; len(encoded) > maxChars {
		encoded = encoded[:maxChars]
		if n := len(encoded); n > 0 && encoded[n-1] >= 0xD800 && encoded[n-1] <= 0xDBFF {
			encoded = encoded[:n-1]
		}
	}
	out := make([]byte, s.Length)
	for i, r := range encoded {
		binary.LittleEndian.PutUint16(out[i*2:], r)
	}
	return out, nil
}

// sizeErr is the detail for a value whose byte count does not match its type.
func sizeErr(typ string, got int, want int) error {
	return fmt.Errorf("%s: %d bytes, want %d", typ, got, want)
}

// ReadBit extracts a single bit from a byte slice.
// bitIndex 0 is the least significant bit of the first byte.
// Returns false if bitIndex is out of range.
func ReadBit(data []byte, bitIndex int) bool {
	byteIdx := bitIndex / 8
	if bitIndex < 0 || byteIdx >= len(data) {
		return false
	}
	bitIdx := bitIndex % 8
	return data[byteIdx]&(1<<uint(bitIdx)) != 0
}

// WriteBit sets or clears a single bit in a byte slice.
// bitIndex 0 is the least significant bit of the first byte.
// Does nothing if bitIndex is out of range.
func WriteBit(data []byte, bitIndex int, value bool) {
	byteIdx := bitIndex / 8
	if bitIndex < 0 || byteIdx >= len(data) {
		return
	}
	bitIdx := bitIndex % 8
	if value {
		data[byteIdx] |= 1 << uint(bitIdx)
	} else {
		data[byteIdx] &^= 1 << uint(bitIdx)
	}
}
