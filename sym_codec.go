package ads

import (
	"bytes"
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

func (s *symbol) parse(data []byte, offset int, datatypes map[string]SymbolUploadDataType) (string, error) {
	start := offset
	// Reject oversized s.Length before arithmetic: uint32 to int wraps on 32-bit Go and a huge Length
	// goes negative, bypassing the bounds guard. Compare in uint64 space.
	if uint64(s.Length) > uint64(len(data)) {
		return "", fmt.Errorf("parse %s: s.Length %d exceeds data buffer size %d", s.DataType, s.Length, len(data))
	}
	stop := start + int(s.Length)
	if start+int(s.Length) > len(data) {
		stop = len(data)
	}

	var newValue string
	if len(s.Children) > 0 {
		for _, value := range s.Children {
			if _, err := value.parse(data[offset:stop], int(value.Offset), datatypes); err != nil {
				return "", fmt.Errorf("parsing child %q: %w", value.Name, err)
			}
		}
		newValue = s.getJSON()
		s.updateValue(newValue)
		return s.Value, nil
	}

	if start+int(s.Length) > len(data) {
		return "", fmt.Errorf("data too short for %s at offset %d: need %d bytes, got %d", s.DataType, start, s.Length, len(data)-start)
	}

	switch s.DataType {
	case "BOOL":
		if stop-start != 1 {
			return "", sizeErr("BOOL", stop-start, 1)
		}
		if data[start:stop][0] > 0 {
			newValue = "true"
		} else {
			newValue = "false"
		}
	case "BYTE", "USINT": // Unsigned Short INT 0 to 255
		if stop-start != 1 {
			return "", sizeErr("BYTE", stop-start, 1)
		}
		newValue = strconv.FormatUint(uint64(data[start]), 10)
	case "SINT": // Short INT -128 to 127
		if stop-start != 1 {
			return "", sizeErr("SINT", stop-start, 1)
		}
		newValue = strconv.FormatInt(int64(int8(data[start])), 10)
	case "UINT", "WORD", "UINT16":
		if stop-start != 2 {
			return "", sizeErr("WORD", stop-start, 2)
		}
		i := binary.LittleEndian.Uint16(data[start:stop])
		newValue = strconv.FormatUint(uint64(i), 10)
	case "UDINT", "DWORD":
		if stop-start != 4 {
			return "", sizeErr("DWORD", stop-start, 4)
		}
		i := binary.LittleEndian.Uint32(data[start:stop])
		newValue = strconv.FormatUint(uint64(i), 10)
	case "INT", "INT16":
		if stop-start != 2 {
			return "", sizeErr("INT", stop-start, 2)
		}
		i := int16(binary.LittleEndian.Uint16(data[start:stop]))
		newValue = strconv.FormatInt(int64(i), 10)
	case "DINT":
		if stop-start != 4 {
			return "", sizeErr("DINT", stop-start, 4)
		}
		i := int32(binary.LittleEndian.Uint32(data[start:stop]))
		newValue = strconv.FormatInt(int64(i), 10)
	case "REAL":
		if stop-start != 4 {
			return "", sizeErr("REAL", stop-start, 4)
		}
		i := binary.LittleEndian.Uint32(data[start:stop])
		f := math.Float32frombits(i)
		newValue = strconv.FormatFloat(float64(f), 'f', -1, 32)
	case "LREAL":
		if stop-start != 8 {
			return "", sizeErr("LREAL", stop-start, 8)
		}
		i := binary.LittleEndian.Uint64(data[start:stop])
		f := math.Float64frombits(i)
		newValue = strconv.FormatFloat(f, 'f', -1, 64)
	case "LINT":
		if stop-start != 8 {
			return "", sizeErr("LINT", stop-start, 8)
		}
		i := int64(binary.LittleEndian.Uint64(data[start:stop]))
		newValue = strconv.FormatInt(i, 10)
	case "ULINT", "LWORD":
		if stop-start != 8 {
			return "", sizeErr("ULINT", stop-start, 8)
		}
		i := binary.LittleEndian.Uint64(data[start:stop])
		newValue = strconv.FormatUint(i, 10)
	case "STRING":
		raw := data[start:stop]
		idx := bytes.IndexByte(raw, 0)
		if idx < 0 {
			idx = len(raw)
		}
		newValue = string(raw[:idx])
	case "WSTRING":
		raw := data[start:stop]
		// Find UTF-16LE null terminator (0x0000 on 2-byte boundary)
		n := len(raw) &^ 1 // round down to even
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
		newValue = string(utf16.Decode(runes))
	case "TIME":
		if stop-start != 4 {
			return "", sizeErr("TIME", stop-start, 4)
		}
		i := binary.LittleEndian.Uint32(data[start:stop])
		t := time.Unix(0, int64(uint64(i)*uint64(time.Millisecond))).UTC()

		newValue = t.Truncate(time.Millisecond).Format("15:04:05.999999999")
	case "TOD", "TIME_OF_DAY":
		if stop-start != 4 {
			return "", sizeErr("TOD", stop-start, 4)
		}
		i := binary.LittleEndian.Uint32(data[start:stop])
		t := time.Unix(0, int64(uint64(i)*uint64(time.Millisecond))).UTC()

		newValue = t.Truncate(time.Millisecond).Format("15:04")
	case "DATE":
		if stop-start != 4 {
			return "", sizeErr("DATE", stop-start, 4)
		}
		i := binary.LittleEndian.Uint32(data[start:stop])
		t := time.Unix(int64(i), 0).UTC()

		newValue = t.Format("2006-01-02")
	case "DT", "DATE_AND_TIME":
		if stop-start != 4 {
			return "", sizeErr("DT", stop-start, 4)
		}
		i := binary.LittleEndian.Uint32(data[start:stop])
		t := time.Unix(int64(i), 0).UTC()

		newValue = t.Truncate(time.Millisecond).Format("2006-01-02 15:04:05")
	default:
		// Try resolving type alias via datatype table (enums, type aliases)
		if datatypes != nil {
			if dt, ok := datatypes[s.DataType]; ok {
				if slices.Contains(parseableTypes, dt.DataType) {
					resolved := *s
					resolved.DataType = dt.DataType
					val, err := resolved.parse(data, offset, nil)
					if err != nil {
						return "", err
					}
					s.updateValue(val)
					return s.Value, nil
				}
			}
		}
		// Use ADST_ numeric type code from protocol (authoritative).
		// The PLC sends the correct base type (e.g., ADSTReal32=4 for a REAL-based alias).
		if resolved := adsTypeToString(s.BaseType); resolved != "" {
			// An array reports its element's ADST_ code with the whole array's Length, so BaseType alone
			// reads 40 bytes as a DINT; children link only if the datatype table resolves it.
			if w := adsTypeWidth(s.BaseType); w > 0 && w != s.Length {
				return "", fmt.Errorf("cannot parse %s: %d bytes, but its base type %s is %d bytes — "+
					"this looks like an array or struct, which needs the datatype table; call LoadSymbols()",
					s.DataType, s.Length, resolved, w)
			}
			cp := *s
			cp.DataType = resolved
			val, err := cp.parse(data, offset, nil)
			if err != nil {
				return "", err
			}
			s.updateValue(val)
			return s.Value, nil
		}
		// Last resort: infer the base type from size when the ADST_ code is unavailable (BaseType=0 or
		// BIGTYPE) and the datatype table did not resolve it; 1/2 bytes only, see inferBaseType.
		if inferred := inferBaseType(s.Length, s.BaseType); inferred != "" {
			s.warnInferenceOnce(
				"symbol", s.DataType, "size", s.Length, "baseType", s.BaseType, "inferred", inferred)
			resolved := *s
			resolved.DataType = inferred
			val, err := resolved.parse(data, offset, nil)
			if err != nil {
				return "", err
			}
			s.updateValue(val)
			return s.Value, nil
		}
		return "", fmt.Errorf("unknown format cannot parse: %s", s.DataType)
	}

	s.updateValue(newValue)
	return s.Value, nil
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

func (s *symbol) writeToNode(value string, datatypes map[string]SymbolUploadDataType) (data []byte, err error) {
	if len(s.Children) > 0 {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal([]byte(value), &fields); err != nil {
			return nil, fmt.Errorf("struct write requires JSON input: %w", err)
		}
		// The whole struct is written, so a member left out would be set to 0 on the PLC,
		// and a key that matches no member names a write that would not happen.
		var missing, unknown []string
		known := make(map[string]bool, 2*len(s.Children))
		for name := range s.Children {
			known[name], known[jsonKey(name)] = true, true
			if _, ok := fields[name]; !ok {
				if _, ok := fields[jsonKey(name)]; !ok {
					missing = append(missing, name)
				}
			}
		}
		for key := range fields {
			if !known[key] {
				unknown = append(unknown, key)
			}
		}
		if len(unknown) > 0 {
			slices.Sort(unknown)
			return nil, fmt.Errorf("write to %s: unknown member %s", s.FullName, strings.Join(unknown[:min(5, len(unknown))], ", "))
		}
		if len(missing) > 0 {
			slices.Sort(missing)
			shown := missing[:min(5, len(missing))]
			return nil, fmt.Errorf("write to %s needs every member, %d missing (%s); a partial write would set them to 0 on the PLC",
				s.FullName, len(missing), strings.Join(shown, ", "))
		}
		buf := make([]byte, s.Length)
		for name, child := range s.Children {
			raw, ok := fields[name]
			if !ok {
				raw = fields[jsonKey(name)]
			}
			// JSON strings are written unquoted (hello); numbers and bools as raw text (42, true)
			var childValue string
			if len(raw) > 0 && raw[0] == '"' {
				if err := json.Unmarshal(raw, &childValue); err != nil {
					return nil, fmt.Errorf("field %q: invalid JSON string: %w", name, err)
				}
			} else {
				childValue = string(raw)
			}
			childBytes, err := child.writeToNode(childValue, datatypes)
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", name, err)
			}
			end64 := uint64(child.Offset) + uint64(child.Length)
			if end64 > uint64(len(buf)) {
				return nil, fmt.Errorf("field %q: offset+length %d exceeds struct size %d", name, end64, len(buf))
			}
			end := uint32(end64)
			copy(buf[child.Offset:end], childBytes)
		}
		return buf, nil
	}

	buf := new(bytes.Buffer)
	dt := s.DataType

	if !slices.Contains(parseableTypes, dt) {
		// Datatype-table lookup first; else fall back to size inference, as the read path in parse()
		// does.
		if datatypes != nil {
			if dtEntry, ok := datatypes[dt]; ok {
				if slices.Contains(parseableTypes, dtEntry.DataType) {
					dt = dtEntry.DataType
				}
			}
		}
		// Then the base type the PLC reported, as parse does; an array reports its element's, so only a
		// matching width counts.
		if !slices.Contains(parseableTypes, dt) {
			if resolved := adsTypeToString(s.BaseType); resolved != "" && adsTypeWidth(s.BaseType) == s.Length {
				dt = resolved
			}
		}
		// Still unparseable: infer from byte size (1/2 bytes only, see inferBaseType).
		if !slices.Contains(parseableTypes, dt) {
			inferred := inferBaseType(s.Length, s.BaseType)
			if inferred == "" {
				return nil, fmt.Errorf("data type %q not parseable and size %d not inferable (only 1/2 byte sizes auto-inferred to avoid REAL/LREAL ambiguity); call LoadSymbols() first or use a known type", s.DataType, s.Length)
			}
			s.warnInferenceOnce(
				"symbol", s.DataType,
				"size", s.Length,
				"baseType", s.BaseType,
				"inferred", inferred)
			dt = inferred
		}
	}
	switch dt {
	case "BOOL":
		v, e := strconv.ParseBool(value)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}

		if v {
			buf.WriteByte(1)
		} else {
			buf.WriteByte(0)
		}
	case "BYTE", "USINT": // Unsigned Short INT 0 to 255
		v, e := strconv.ParseUint(value, 10, 8)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}
		buf.WriteByte(uint8(v))
	case "UINT", "WORD", "UINT16":
		v, e := strconv.ParseUint(value, 10, 16)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}

		v16 := uint16(v)
		if err := binary.Write(buf, binary.LittleEndian, &v16); err != nil {
			return nil, fmt.Errorf("binary.Write UINT failed: %w", err)
		}
	case "UDINT", "DWORD":
		v, e := strconv.ParseUint(value, 10, 32)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}

		v32 := uint32(v)
		if err := binary.Write(buf, binary.LittleEndian, &v32); err != nil {
			return nil, fmt.Errorf("binary.Write UDINT failed: %w", err)
		}

	case "SINT": // Short INT -128 to 127
		v, e := strconv.ParseInt(value, 10, 8)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}
		buf.WriteByte(byte(int8(v)))
	case "INT", "INT16":
		v, e := strconv.ParseInt(value, 10, 16)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}

		v16 := int16(v)
		if err := binary.Write(buf, binary.LittleEndian, &v16); err != nil {
			return nil, fmt.Errorf("binary.Write INT failed: %w", err)
		}
	case "DINT":
		v, e := strconv.ParseInt(value, 10, 32)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}

		v32 := int32(v)
		if err := binary.Write(buf, binary.LittleEndian, &v32); err != nil {
			return nil, fmt.Errorf("binary.Write DINT failed: %w", err)
		}

	case "REAL":
		v, e := strconv.ParseFloat(value, 32)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}

		v32 := math.Float32bits(float32(v))
		if err := binary.Write(buf, binary.LittleEndian, &v32); err != nil {
			return nil, fmt.Errorf("binary.Write REAL failed: %w", err)
		}
	case "LREAL":
		v, e := strconv.ParseFloat(value, 64)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}

		v64 := math.Float64bits(v)
		if err := binary.Write(buf, binary.LittleEndian, &v64); err != nil {
			return nil, fmt.Errorf("binary.Write LREAL failed: %w", err)
		}
	case "LINT":
		v, e := strconv.ParseInt(value, 10, 64)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}
		if err := binary.Write(buf, binary.LittleEndian, &v); err != nil {
			return nil, fmt.Errorf("binary.Write LINT failed: %w", err)
		}
	case "ULINT", "LWORD":
		v, e := strconv.ParseUint(value, 10, 64)
		if e != nil {
			return nil, fmt.Errorf("%q: %w", value, e)
		}
		if err := binary.Write(buf, binary.LittleEndian, &v); err != nil {
			return nil, fmt.Errorf("binary.Write ULINT failed: %w", err)
		}
	case "TIME":
		t, e := time.Parse("15:04:05.999999999", value)
		if e != nil {
			t, e = time.Parse("15:04:05", value)
			if e != nil {
				return nil, fmt.Errorf("TIME: expected format 15:04:05 or 15:04:05.999999999: %w", e)
			}
		}
		target := time.Date(1970, 1, 1, t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)
		ms := uint32(target.UnixNano() / int64(time.Millisecond))
		if err := binary.Write(buf, binary.LittleEndian, &ms); err != nil {
			return nil, fmt.Errorf("binary.Write TIME failed: %w", err)
		}
	case "TOD", "TIME_OF_DAY":
		t, e := time.Parse("15:04", value)
		if e != nil {
			return nil, fmt.Errorf("TOD: expected format 15:04: %w", e)
		}
		target := time.Date(1970, 1, 1, t.Hour(), t.Minute(), 0, 0, time.UTC)
		ms := uint32(target.UnixNano() / int64(time.Millisecond))
		if err := binary.Write(buf, binary.LittleEndian, &ms); err != nil {
			return nil, fmt.Errorf("binary.Write TOD failed: %w", err)
		}
	case "DATE":
		t, e := time.Parse("2006-01-02", value)
		if e != nil {
			return nil, fmt.Errorf("DATE: expected format 2006-01-02: %w", e)
		}
		// Inverse of parse(): parse uses time.Unix(0, i*second) then Format in local TZ
		target := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
		secs := uint32(target.Unix())
		if err := binary.Write(buf, binary.LittleEndian, &secs); err != nil {
			return nil, fmt.Errorf("binary.Write DATE failed: %w", err)
		}
	case "DT", "DATE_AND_TIME":
		t, e := time.Parse("2006-01-02 15:04:05", value)
		if e != nil {
			return nil, fmt.Errorf("DT: expected format 2006-01-02 15:04:05: %w", e)
		}
		target := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), 0, time.UTC)
		secs := uint32(target.Unix())
		if err := binary.Write(buf, binary.LittleEndian, &secs); err != nil {
			return nil, fmt.Errorf("binary.Write DT failed: %w", err)
		}
	case "STRING":
		// Refuse a STRING with Length=0: the PLC needs 1 byte for the terminator and a 0-byte payload
		// silently truncates.
		if s.Length < 1 {
			return nil, fmt.Errorf("STRING write requires s.Length >= 1, got %d", s.Length)
		}
		newBuf := make([]byte, s.Length)
		// Reserve last byte for null terminator — PLC expects null-terminated strings.
		maxLen := int(s.Length) - 1
		src := []byte(value)
		if len(src) > maxLen {
			src = src[:maxLen]
		}
		copy(newBuf, src)
		buf.Write(newBuf)
	case "WSTRING":
		// WSTRING needs at least 2 bytes for the UTF-16 null terminator.
		if s.Length < 2 {
			return nil, fmt.Errorf("WSTRING write requires s.Length >= 2, got %d", s.Length)
		}
		encoded := utf16.Encode([]rune(value))
		newBuf := make([]byte, s.Length)
		maxChars := (int(s.Length) - 2) / 2 // reserve 2 bytes for null terminator
		if len(encoded) > maxChars {
			encoded = encoded[:maxChars]
			// Truncating inside a UTF-16 surrogate pair: drop the trailing high surrogate (invalid
			// sequence).
			if len(encoded) > 0 {
				last := encoded[len(encoded)-1]
				if last >= 0xD800 && last <= 0xDBFF {
					encoded = encoded[:len(encoded)-1]
				}
			}
		}
		for i, r := range encoded {
			binary.LittleEndian.PutUint16(newBuf[i*2:], r)
		}
		buf.Write(newBuf)
	default:
		return nil, fmt.Errorf("datatype %q write is not implemented yet", s.DataType)
	}
	return buf.Bytes(), nil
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
