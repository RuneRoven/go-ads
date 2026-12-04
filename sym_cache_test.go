package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// F-15: PLC-controlled Elements with no sanity cap allows DoS via huge map allocation.
// Cap at 1M entries per level. Reject and return empty map.
//
// Validates: R-SYM-002.
func TestMakeArrayChildren_CapsExcessiveElements(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: 0, Elements: 10_000_000}} // 10M
	got := makeArrayChildren(context.Background(), levels, "INT", 20_000_000, nil)
	if got == nil {
		t.Fatalf("expected non-nil empty map on cap-exceeded, got nil")
	}
	if len(got) != 0 {
		t.Errorf("expected zero children when Elements exceeds cap, got %d", len(got))
	}
}

// F-15: an upper bound past DINT's range must be rejected.
//
// Validates: R-SYM-002.
func TestMakeArrayChildren_RejectsOverflowBound(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: math.MaxInt32 - 0x0F, Elements: 0x20}} // upper bound past MaxInt32
	got := makeArrayChildren(context.Background(), levels, "INT", 64, nil)
	if got == nil {
		t.Fatalf("expected non-nil empty map on overflow, got nil")
	}
	if len(got) != 0 {
		t.Errorf("expected zero children on DINT overflow, got %d", len(got))
	}
}

// The lower bound is a DINT: ARRAY[-9..9] arrives as 0xFFFFFFF7 and names its
// elements [-9] to [9], laid out from -9 upwards.
func TestMakeArrayChildren_NegativeLowerBound(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: uint32(0xFFFFFFF7), Elements: 19}}
	got := makeArrayChildren(context.Background(), levels, "DINT", 76, nil)
	if len(got) != 19 {
		t.Fatalf("got %d children, want 19", len(got))
	}
	for i := -9; i <= 9; i++ {
		c, ok := got[fmt.Sprintf("[%d]", i)]
		if !ok {
			t.Errorf("element [%d] missing", i)
			continue
		}
		if want := uint32((i + 9) * 4); c.DatatypeEntry.Offs != want {
			t.Errorf("[%d]: offset %d, want %d", i, c.DatatypeEntry.Offs, want)
		}
	}
}

// Parsing an ARRAY[-9..9] gives elements named [-9]..[9], each decoded to its
// signed value at the right offset.
func TestParseNegativeBoundArray(t *testing.T) {
	const typeName = "ARRAY [-9..9] OF DINT"
	datatypes := map[string]SymbolUploadDataType{
		typeName: {
			Name: typeName, DataType: "DINT", DatatypeEntry: datatypeEntry{Size: 76, ArrayDim: 1},
			Children: makeArrayChildren(context.Background(), []datatypeArrayInfo{{LBound: uint32(0xFFFFFFF7), Elements: 19}}, "DINT", 76, nil),
		},
	}
	sym := addSymbol(context.Background(), symbolUploadSymbol{Name: "MAIN.a", DataType: typeName, SymbolEntry: symbolEntry{Size: 76}}, datatypes, nil)
	data := make([]byte, 76)
	for i := 0; i < 19; i++ {
		binary.LittleEndian.PutUint32(data[i*4:], uint32(int32(i-9)))
	}
	if _, err := sym.parse(context.Background(), data, 0, datatypes); err != nil {
		t.Fatal(err)
	}
	for i := -9; i <= 9; i++ {
		name := fmt.Sprintf("[%d]", i)
		c, ok := sym.Children[name]
		if !ok {
			t.Fatalf("element %s missing", name)
		}
		if want := "MAIN.a" + name; c.FullName != want {
			t.Errorf("element %s: FullName = %q, want %q", name, c.FullName, want)
		}
		if want := strconv.Itoa(i); c.Value != want {
			t.Errorf("element %s: Value = %q, want %q", name, c.Value, want)
		}
	}
}

// Happy path: small array of 4 elements still works after the cap is added.
//
// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins makeArrayChildren happy-path output keys ("[0]".."[3]") for a 4-element array.
func TestMakeArrayChildren_HappyPath(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: 0, Elements: 4}}
	got := makeArrayChildren(context.Background(), levels, "INT", 8, nil) // 8 bytes / 4 = 2 bytes each
	if len(got) != 4 {
		t.Errorf("expected 4 children, got %d", len(got))
	}
	for i := 0; i < 4; i++ {
		key := fmt.Sprintf("[%d]", i)
		if _, ok := got[key]; !ok {
			t.Errorf("missing child %q", key)
		}
	}
}

// --- parseUploadSymbolInfoDataTypes ---

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins empty-buffer parse → empty map, no error.
func TestParseUploadSymbolInfoDataTypes_Empty(t *testing.T) {
	datatypes, err := parseUploadSymbolInfoDataTypes(context.Background(), []byte{}, nil)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if len(datatypes) != 0 {
		t.Errorf("expected empty map, got %d entries", len(datatypes))
	}
}

// --- parseUploadSymbolInfoSymbols ---

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins empty-buffer symbol-list parse → empty map, no error.
func TestParseUploadSymbolInfoSymbols_Empty(t *testing.T) {
	symbols, err := parseUploadSymbolInfoSymbols(context.Background(), []byte{}, nil, nil)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if len(symbols) != 0 {
		t.Errorf("expected empty map, got %d entries", len(symbols))
	}
}

// --- addOffset / addChildren ---

// Validates: R-SYM-007.
func TestAddOffsetEmptySegmentName(t *testing.T) {
	parent := &symbol{Name: "parent", FullName: "MAIN.parent"}
	dt := &SymbolUploadDataType{
		Children: map[string]*SymbolUploadDataType{
			"": {Name: "", DataType: "INT", DatatypeEntry: datatypeEntry{Size: 2}},
		},
	}
	children := dt.addOffset(context.Background(), parent, nil, 0, nil)
	// Empty segment name should be skipped (F-06 fix)
	if len(children) != 0 {
		t.Errorf("expected 0 children for empty segment name, got %d", len(children))
	}
}

// Validates: R-SYM-007.
func TestAddOffsetFullNameWithDot(t *testing.T) {
	parent := &symbol{Name: "motor", FullName: "MAIN.motor"}
	dt := &SymbolUploadDataType{
		Children: map[string]*SymbolUploadDataType{
			"speed": {Name: "speed", DataType: "INT", DatatypeEntry: datatypeEntry{Size: 2, Offs: 0}},
		},
	}
	children := dt.addOffset(context.Background(), parent, nil, 0, nil)
	child, ok := children["speed"]
	if !ok {
		t.Fatal("expected child 'speed'")
	}
	if child.FullName != "MAIN.motor.speed" {
		t.Errorf("FullName = %q, want %q", child.FullName, "MAIN.motor.speed")
	}
}

// Validates: R-SYM-007.
func TestAddOffsetArrayFullName(t *testing.T) {
	// Array children have names like "[0]", "[1]" — should use parent.FullName (F-05 fix)
	parent := &symbol{Name: "arr", FullName: "MAIN.arr"}
	dt := &SymbolUploadDataType{
		Children: map[string]*SymbolUploadDataType{
			"[0]": {Name: "[0]", DataType: "INT", DatatypeEntry: datatypeEntry{Size: 2, Offs: 0}},
			"[1]": {Name: "[1]", DataType: "INT", DatatypeEntry: datatypeEntry{Size: 2, Offs: 2}},
		},
	}
	children := dt.addOffset(context.Background(), parent, nil, 0, nil)
	child0, ok := children["[0]"]
	if !ok {
		t.Fatal("expected child '[0]'")
	}
	// Should be "MAIN.arr[0]", NOT "arr[0]"
	if child0.FullName != "MAIN.arr[0]" {
		t.Errorf("FullName = %q, want %q", child0.FullName, "MAIN.arr[0]")
	}
}

// Validates: R-SYM-008.
func TestParseEnumNestedInStruct(t *testing.T) {
	// Non-strict enum: TwinCAT includes enum constants as sub-items; without the isEnumDataType
	// guard, addOffset expands them as struct children and breaks parse.
	t.Run("non-strict enum with children", func(t *testing.T) {
		datatypes := map[string]SymbolUploadDataType{
			"E_MotorState": {
				Name:     "E_MotorState",
				DataType: "DINT",
				DatatypeEntry: datatypeEntry{
					Size:     4,
					SubItems: 3, // enum has 3 constants
				},
				Children: map[string]*SymbolUploadDataType{
					"Idle":    {Name: "Idle", DataType: "DINT", DatatypeEntry: datatypeEntry{Size: 4}},
					"Running": {Name: "Running", DataType: "DINT", DatatypeEntry: datatypeEntry{Size: 4}},
					"Error":   {Name: "Error", DataType: "DINT", DatatypeEntry: datatypeEntry{Size: 4}},
				},
			},
			"ST_Motor": {
				Name:     "ST_Motor",
				DataType: "",
				DatatypeEntry: datatypeEntry{
					Size:     8,
					SubItems: 2,
				},
				Children: map[string]*SymbolUploadDataType{
					"state": {Name: "state", DataType: "E_MotorState", DatatypeEntry: datatypeEntry{Size: 4, Offs: 0}},
					"speed": {Name: "speed", DataType: "INT", DatatypeEntry: datatypeEntry{Size: 2, Offs: 4}},
				},
			},
		}

		motorSym := &symbol{
			Name: "motor", FullName: "MAIN.motor",
			DataType: "ST_Motor", Length: 8, Group: 0x4040,
		}
		dt := datatypes["ST_Motor"]
		motorSym.Children = dt.addOffset(context.Background(), motorSym, datatypes, motorSym.Group, nil)

		// Wire data: state=2 (Running, DINT), speed=1500 (INT)
		data := make([]byte, 8)
		binary.LittleEndian.PutUint32(data[0:4], 2)
		binary.LittleEndian.PutUint16(data[4:6], 1500)

		value, err := motorSym.parse(context.Background(), data, 0, datatypes)
		if err != nil {
			t.Fatalf("parse error: %v", err)
		}
		t.Logf("parsed value: %s", value)

		stateChild := motorSym.Children["state"]
		if stateChild == nil {
			t.Fatal("expected child 'state'")
		}
		if stateChild.Value != "2" {
			t.Errorf("state value = %q, want %q", stateChild.Value, "2")
		}
		// Enum child must NOT have children (enum constants must not be expanded)
		if len(stateChild.Children) != 0 {
			t.Errorf("enum child should have 0 children, got %d", len(stateChild.Children))
		}

		speedChild := motorSym.Children["speed"]
		if speedChild == nil {
			t.Fatal("expected child 'speed'")
		}
		if speedChild.Value != "1500" {
			t.Errorf("speed value = %q, want %q", speedChild.Value, "1500")
		}
	})

	// Strict enum (TC3 with {attribute 'strict'}): no sub-items in datatype,
	// just a base type. This is what TC3 actually reports for qualified enums.
	t.Run("strict enum no children", func(t *testing.T) {
		datatypes := map[string]SymbolUploadDataType{
			"E_MachineState": {
				Name:     "E_MachineState",
				DataType: "DINT",
				DatatypeEntry: datatypeEntry{
					Size:     4,
					SubItems: 0, // strict: no enum constants exposed
				},
			},
			"ST_Motor": {
				Name:     "ST_Motor",
				DataType: "",
				DatatypeEntry: datatypeEntry{
					Size:     8,
					SubItems: 2,
				},
				Children: map[string]*SymbolUploadDataType{
					"state": {Name: "state", DataType: "E_MachineState", DatatypeEntry: datatypeEntry{Size: 4, Offs: 0}},
					"speed": {Name: "speed", DataType: "INT", DatatypeEntry: datatypeEntry{Size: 2, Offs: 4}},
				},
			},
		}

		motorSym := &symbol{
			Name: "motor", FullName: "MAIN.motor",
			DataType: "ST_Motor", Length: 8, Group: 0x4040,
		}
		dt := datatypes["ST_Motor"]
		motorSym.Children = dt.addOffset(context.Background(), motorSym, datatypes, motorSym.Group, nil)

		data := make([]byte, 8)
		binary.LittleEndian.PutUint32(data[0:4], 4) // ERROR=4
		binary.LittleEndian.PutUint16(data[4:6], 750)

		value, err := motorSym.parse(context.Background(), data, 0, datatypes)
		if err != nil {
			t.Fatalf("parse error: %v", err)
		}
		t.Logf("parsed value: %s", value)

		stateChild := motorSym.Children["state"]
		if stateChild == nil {
			t.Fatal("expected child 'state'")
		}
		if stateChild.Value != "4" {
			t.Errorf("state value = %q, want %q", stateChild.Value, "4")
		}
	})
}

// Validates: R-SYM-008.
func TestParseEnumWithoutDatatypes(t *testing.T) {
	// Nil datatypes table (on-demand): enum base type is inferred from byte size, only for 1 and 2.
	// 4 and 8 are ambiguous with REAL/LREAL, so the parser surfaces "unknown format" for LoadSymbols.
	successCases := []struct {
		name     string
		dataType string
		size     uint32
		data     []byte
		want     string
	}{
		{"1-byte enum", "E_SmallState", 1, []byte{42}, "42"},
		{"2-byte enum", "E_WordState", 2, func() []byte { b := make([]byte, 2); binary.LittleEndian.PutUint16(b, 1500); return b }(), "1500"},
	}
	for _, tt := range successCases {
		t.Run(tt.name, func(t *testing.T) {
			sym := &symbol{
				Name:     "testEnum",
				FullName: "MAIN.testEnum",
				DataType: tt.dataType,
				Length:   tt.size,
			}
			// Pass nil datatypes — simulates on-demand mode
			value, err := sym.parse(context.Background(), tt.data, 0, nil)
			if err != nil {
				t.Fatalf("parse error: %v", err)
			}
			if value != tt.want {
				t.Errorf("got %q, want %q", value, tt.want)
			}
		})
	}

	// 4- and 8-byte unknown types must NOT be inferred (REAL/LREAL alias vs DINT/LINT enum); the
	// parser must surface "unknown format" to push the caller to LoadSymbols.
	refusedCases := []struct {
		name     string
		dataType string
		size     uint32
	}{
		{"4-byte unknown refused (REAL/DINT ambiguity)", "E_MachineState", 4},
		{"8-byte unknown refused (LREAL/LINT ambiguity)", "E_BigState", 8},
	}
	for _, tt := range refusedCases {
		t.Run(tt.name, func(t *testing.T) {
			sym := &symbol{
				Name:     "testEnum",
				FullName: "MAIN.testEnum",
				DataType: tt.dataType,
				Length:   tt.size,
			}
			_, err := sym.parse(context.Background(), make([]byte, tt.size), 0, nil)
			if err == nil {
				t.Fatalf("expected parse to refuse %d-byte inference, got nil", tt.size)
			}
		})
	}

	// Verify non-standard sizes still error
	t.Run("3-byte unknown type still errors", func(t *testing.T) {
		sym := &symbol{
			Name: "weird", FullName: "MAIN.weird",
			DataType: "UNKNOWN_TYPE", Length: 3,
		}
		_, err := sym.parse(context.Background(), []byte{1, 2, 3}, 0, nil)
		if err == nil {
			t.Fatal("expected error for 3-byte unknown type")
		}
	})
}

// Validates: R-SYM-008.
func TestArrayTypedefNotMistakenForEnum(t *testing.T) {
	// A typedef array (TYPE MyInts : ARRAY[0..2] OF INT) has Children and DataType="INT" like an
	// enum; ArrayDim > 0 tells them apart.
	datatypes := map[string]SymbolUploadDataType{
		"MyInts": {
			Name:     "MyInts",
			DataType: "INT",
			DatatypeEntry: datatypeEntry{
				Size:     6, // 3 x INT(2)
				ArrayDim: 1,
			},
			Children: map[string]*SymbolUploadDataType{
				"[0]": {Name: "[0]", DataType: "INT", DatatypeEntry: datatypeEntry{Size: 2, Offs: 0}},
				"[1]": {Name: "[1]", DataType: "INT", DatatypeEntry: datatypeEntry{Size: 2, Offs: 2}},
				"[2]": {Name: "[2]", DataType: "INT", DatatypeEntry: datatypeEntry{Size: 2, Offs: 4}},
			},
		},
		"ST_WithArray": {
			Name:     "ST_WithArray",
			DataType: "",
			DatatypeEntry: datatypeEntry{
				Size:     8,
				SubItems: 2,
			},
			Children: map[string]*SymbolUploadDataType{
				"values": {Name: "values", DataType: "MyInts", DatatypeEntry: datatypeEntry{Size: 6, Offs: 0}},
				"count":  {Name: "count", DataType: "INT", DatatypeEntry: datatypeEntry{Size: 2, Offs: 6}},
			},
		},
	}

	parent := &symbol{
		Name:     "s",
		FullName: "MAIN.s",
		DataType: "ST_WithArray",
		Length:   8,
		Group:    0x4040,
		Offset:   0,
	}
	dt := datatypes["ST_WithArray"]
	parent.Children = dt.addOffset(context.Background(), parent, datatypes, parent.Group, nil)

	// "values" child must have array element children expanded
	valuesChild, ok := parent.Children["values"]
	if !ok {
		t.Fatal("expected child 'values'")
	}
	if len(valuesChild.Children) != 3 {
		t.Fatalf("expected 3 array children for 'values', got %d", len(valuesChild.Children))
	}

	// Parse: values=[10, 20, 30], count=3
	data := make([]byte, 8)
	binary.LittleEndian.PutUint16(data[0:2], 10)
	binary.LittleEndian.PutUint16(data[2:4], 20)
	binary.LittleEndian.PutUint16(data[4:6], 30)
	binary.LittleEndian.PutUint16(data[6:8], 3)

	value, err := parent.parse(context.Background(), data, 0, datatypes)
	if err != nil {
		t.Fatalf("parse error: %v", err)
	}
	t.Logf("parsed: %s", value)

	countChild, ok := parent.Children["count"]
	if !ok {
		t.Fatal("expected child 'count'")
	}
	if countChild.Value != "3" {
		t.Errorf("count = %q, want %q", countChild.Value, "3")
	}
}

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins addChildren utility — child symbol added to parent map under FullName key.
func TestAddChildren(t *testing.T) {
	child := &symbol{Name: "x", FullName: "s.x", DataType: "INT", Length: 2}
	parent := &symbol{
		Name: "s", FullName: "s", DataType: "ST_S", Length: 2,
		Children: map[string]*symbol{"x": child},
	}
	symbols := map[string]*symbol{"s": parent}
	addChildren(parent, symbols)
	if _, ok := symbols["s.x"]; !ok {
		t.Error("expected child 's.x' to be added to symbols map")
	}
}

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins addChildren no-clobber: pre-existing entry under same key is preserved.
func TestAddChildrenNoDuplicates(t *testing.T) {
	child := &symbol{Name: "x", FullName: "s.x", DataType: "INT", Length: 2}
	parent := &symbol{
		Name: "s", FullName: "s", DataType: "ST_S", Length: 2,
		Children: map[string]*symbol{"x": child},
	}
	// Pre-populate to ensure it doesn't overwrite
	existing := &symbol{Name: "x", FullName: "s.x", DataType: "DINT", Length: 4}
	symbols := map[string]*symbol{"s": parent, "s.x": existing}
	addChildren(parent, symbols)
	if symbols["s.x"].DataType != "DINT" {
		t.Error("addChildren should not overwrite existing symbols")
	}
}

// --- makeArrayChildren ---

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins 1-D 3-element array child generation (keys "[0]".."[2]").
func TestMakeArrayChildren(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: 0, Elements: 3}}
	children := makeArrayChildren(context.Background(), levels, "INT", 6, nil)
	if len(children) != 3 {
		t.Fatalf("expected 3 children, got %d", len(children))
	}
	for i := 0; i < 3; i++ {
		name := "[" + strconv.Itoa(i) + "]"
		child, ok := children[name]
		if !ok {
			t.Errorf("missing child %s", name)
			continue
		}
		if child.DataType != "INT" {
			t.Errorf("child %s datatype = %q, want %q", name, child.DataType, "INT")
		}
		if child.DatatypeEntry.Size != 2 {
			t.Errorf("child %s size = %d, want 2", name, child.DatatypeEntry.Size)
		}
	}
}

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins makeArrayChildren on nil levels → empty map.
func TestMakeArrayChildrenEmpty(t *testing.T) {
	children := makeArrayChildren(context.Background(), nil, "INT", 6, nil)
	if len(children) != 0 {
		t.Errorf("expected 0 children for empty levels, got %d", len(children))
	}
}

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins makeArrayChildren key indexing offset by LBound (LBound=5 → "[5]","[6]").
func TestMakeArrayChildrenNonZeroLBound(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: 5, Elements: 2}}
	children := makeArrayChildren(context.Background(), levels, "BYTE", 2, nil)
	if _, ok := children["[5]"]; !ok {
		t.Error("expected child '[5]'")
	}
	if _, ok := children["[6]"]; !ok {
		t.Error("expected child '[6]'")
	}
}

// A 2-D array has one flat level named as the PLC names it, [row,col], laid
// out with the last index fastest.
func TestMakeArrayChildren_2D(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: 0, Elements: 2}, {LBound: 0, Elements: 3}}
	children := makeArrayChildren(context.Background(), levels, "INT", 12, nil)
	if len(children) != 6 {
		t.Fatalf("got %d children, want 6", len(children))
	}
	for row := range 2 {
		for col := range 3 {
			name := fmt.Sprintf("[%d,%d]", row, col)
			c, ok := children[name]
			if !ok {
				t.Errorf("missing %s", name)
				continue
			}
			if want := uint32((row*3 + col) * 2); c.DatatypeEntry.Offs != want || c.DatatypeEntry.Size != 2 || len(c.Children) != 0 {
				t.Errorf("%s: offset %d size %d children %d, want offset %d size 2 no children",
					name, c.DatatypeEntry.Offs, c.DatatypeEntry.Size, len(c.Children), want)
			}
		}
	}
}

// A symbol of a 2-D array type decodes every element, and each element's
// FullName is the name the PLC resolves.
func TestAddSymbol_2DArrayParses(t *testing.T) {
	const typeName = "ARRAY [0..2,0..2] OF INT"
	levels := []datatypeArrayInfo{{LBound: 0, Elements: 3}, {LBound: 0, Elements: 3}}
	datatypes := map[string]SymbolUploadDataType{
		typeName: {
			Name:          typeName,
			DataType:      "INT",
			DatatypeEntry: datatypeEntry{Size: 18, ArrayDim: 2},
			Children:      makeArrayChildren(context.Background(), levels, "INT", 18, nil),
		},
	}
	sym := addSymbol(context.Background(), symbolUploadSymbol{
		Name:        "MAIN.a",
		DataType:    typeName,
		SymbolEntry: symbolEntry{Size: 18},
	}, datatypes, nil)

	data := make([]byte, 18)
	for i := range 9 {
		binary.LittleEndian.PutUint16(data[i*2:], uint16(i))
	}
	if _, err := sym.parse(context.Background(), data, 0, datatypes); err != nil {
		t.Fatalf("parse: %v", err)
	}
	for row := range 3 {
		for col := range 3 {
			name := fmt.Sprintf("[%d,%d]", row, col)
			e := sym.Children[name]
			if e == nil {
				t.Fatalf("missing %s", name)
			}
			if want := "MAIN.a" + name; e.FullName != want {
				t.Errorf("FullName %q, want %q", e.FullName, want)
			}
			if want := strconv.Itoa(row*3 + col); e.Value != want {
				t.Errorf("%s = %q, want %s", e.FullName, e.Value, want)
			}
		}
	}
	got := sym.getJSON(context.Background())
	if !strings.Contains(got, `"\"[1,2]\"":5`) {
		t.Errorf("JSON %s lacks element [1,2] = 5", got)
	}
}

// Negative bounds in several dimensions: [-1..0, 1..2] names [-1,1] first.
func TestMakeArrayChildren_NegativeMultiDim(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: uint32(0xFFFFFFFF), Elements: 2}, {LBound: 1, Elements: 2}}
	children := makeArrayChildren(context.Background(), levels, "INT", 8, nil)
	want := map[string]uint32{"[-1,1]": 0, "[-1,2]": 2, "[0,1]": 4, "[0,2]": 6}
	if len(children) != len(want) {
		t.Fatalf("got %d children, want %d", len(children), len(want))
	}
	for name, off := range want {
		if c, ok := children[name]; !ok || c.DatatypeEntry.Offs != off {
			t.Errorf("%s: present %v, want offset %d", name, ok, off)
		}
	}
}

// A 3-D array is one flat level too: [i,j,k], one BYTE each.
func TestMakeArrayChildren_3D(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: 0, Elements: 2}, {LBound: 0, Elements: 2}, {LBound: 0, Elements: 2}}
	children := makeArrayChildren(context.Background(), levels, "BYTE", 8, nil)
	if len(children) != 8 {
		t.Fatalf("got %d children, want 8", len(children))
	}
	if c := children["[1,0,1]"]; c == nil || c.DatatypeEntry.Offs != 5 || c.DatatypeEntry.Size != 1 {
		t.Errorf("[1,0,1] = %+v, want offset 5 size 1", c)
	}
}

// A size that is not a whole number of elements is logged, not silently used.
func TestMakeArrayChildren_WarnsOnUnevenSize(t *testing.T) {
	var buf bytes.Buffer
	lg := slog.New(slog.NewTextHandler(&buf, nil))
	makeArrayChildren(context.Background(), []datatypeArrayInfo{{LBound: 0, Elements: 3}}, "INT", 7, lg)
	if !strings.Contains(buf.String(), "code="+string(CodeSymbolArrayUneven)) {
		t.Errorf("no warning for 7 bytes over 3 elements; log: %q", buf.String())
	}
}

// The element cap applies to all dimensions together, not each alone.
func TestMakeArrayChildren_CapsTotalElements(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: 0, Elements: 2000}, {LBound: 0, Elements: 2000}}
	if got := makeArrayChildren(context.Background(), levels, "BYTE", 4_000_000, nil); len(got) != 0 {
		t.Errorf("got %d children for 4M elements, want none", len(got))
	}
}

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins zero-length array → empty children map.
func TestMakeArrayChildren_ZeroElements(t *testing.T) {
	levels := []datatypeArrayInfo{{LBound: 0, Elements: 0}}
	children := makeArrayChildren(context.Background(), levels, "INT", 0, nil)
	if len(children) != 0 {
		t.Errorf("expected 0 children for zero elements, got %d", len(children))
	}
}

// --- inferBaseType ---

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins size→base-type mapping: only 1 (SINT) and 2 (INT) are inferred; 4 and 8 are refused
// regardless of BaseType (REAL/LREAL vs DINT/LINT ambiguity). baseType is accepted for future use
// but does not affect the result.
func TestInferBaseType(t *testing.T) {
	tests := []struct {
		size     uint32
		baseType ADSDataType
		want     string
	}{
		{1, 0, "SINT"},
		{2, 0, "INT"},
		{4, 0, ""},           // refused: REAL/DINT ambiguity
		{8, 0, ""},           // refused: LREAL/LINT ambiguity
		{4, ADSTBigType, ""}, // refused even for BIGTYPE — caller must LoadSymbols
		{8, ADSTBigType, ""},
		{3, 0, ""},
		{16, 0, ""},
		{0, 0, ""},
	}
	for _, tt := range tests {
		got := inferBaseType(tt.size, tt.baseType)
		if got != tt.want {
			t.Errorf("inferBaseType(size=%d, baseType=%d) = %q, want %q", tt.size, tt.baseType, got, tt.want)
		}
	}
}

// --- GetJSON ---

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins Sym.GetJSON for plain INT scalar (raw numeric literal, no quoting).
func TestGetJSON(t *testing.T) {
	sym := &symbol{DataType: "INT", Length: 2, Value: "42"}
	json := sym.getJSON(context.Background())
	if json != "42" {
		t.Errorf("got %q, want %q", json, "42")
	}
}

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins BOOL JSON encoding (raw "true"/"false", no quoting).
func TestGetJSONBool(t *testing.T) {
	sym := &symbol{DataType: "BOOL", Length: 1, Value: "true"}
	json := sym.getJSON(context.Background())
	if json != "true" {
		t.Errorf("got %q, want %q", json, "true")
	}
}

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins STRING JSON quoting (value wrapped in double-quotes).
func TestGetJSONString(t *testing.T) {
	sym := &symbol{DataType: "STRING", Length: 20, Value: "hello"}
	json := sym.getJSON(context.Background())
	if json != `"hello"` {
		t.Errorf("got %q, want %q", json, `"hello"`)
	}
}

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins struct JSON encoding via nested-children traversal.
func TestGetJSONStruct(t *testing.T) {
	child := &symbol{Name: "x", FullName: "s.x", DataType: "INT", Length: 2, Value: "10"}
	parent := &symbol{
		Name: "s", FullName: "s", DataType: "ST_S", Length: 2,
		Children: map[string]*symbol{"x": child},
	}
	json := parent.getJSON(context.Background())
	if !strings.Contains(json, "10") {
		t.Errorf("expected JSON to contain value 10, got %q", json)
	}
}

// Validates: NO-SPEC (regression guard, awaiting spec backfill).
// Pins empty STRING value → JSON empty-quoted string `""`.
func TestGetJSON_EmptyValue(t *testing.T) {
	sym := &symbol{DataType: "STRING", Length: 10, Value: ""}
	json := sym.getJSON(context.Background())
	if json != `""` {
		t.Errorf("got %q, want %q", json, `""`)
	}
}

// LINT (int64) values above 2^53 must round-trip through GetJSON without
// precision loss. Prior implementation parsed all non-bool/non-string
// scalars as float64, silently rounding LINT values like 2^60.
func TestGetJSON_LINTPrecision(t *testing.T) {
	const big = "1152921504606846976" // 2^60, unrepresentable exactly in float64
	sym := &symbol{DataType: "LINT", Length: 8, Value: big}
	got := sym.getJSON(context.Background())
	if got != big {
		t.Errorf("LINT precision lost: got %s, want %s", got, big)
	}
}

// ULINT (uint64) values above 2^53 must round-trip through GetJSON
// without precision loss.
func TestGetJSON_ULINTPrecision(t *testing.T) {
	const big = "18446744073709551615" // uint64 max
	sym := &symbol{DataType: "ULINT", Length: 8, Value: big}
	got := sym.getJSON(context.Background())
	if got != big {
		t.Errorf("ULINT precision lost: got %s, want %s", got, big)
	}
}

// REAL stays float64-encoded (decimal point in output).
func TestGetJSON_REALAsFloat(t *testing.T) {
	sym := &symbol{DataType: "REAL", Length: 4, Value: "3.5"}
	got := sym.getJSON(context.Background())
	if got != "3.5" {
		t.Errorf("REAL: got %s, want 3.5", got)
	}
}

// Validates: NO-SPEC.
func TestGetJSON_WSTRINGAsString(t *testing.T) {
	sym := &symbol{
		Name:     "MyWString",
		FullName: "GVL.MyWString",
		DataType: "WSTRING",
		Value:    "Hello World",
	}
	got := sym.getJSON(context.Background())
	if got != `"Hello World"` {
		t.Errorf("expected WSTRING as JSON string, got %s", got)
	}
}

// --- parseUploadSymbolInfoSymbols with real data ---

// Validates: R-CACHE-006 (case-insensitive key).
func TestParseUploadSymbolInfoSymbols_SingleSymbol(t *testing.T) {
	// Build a minimal symbol entry: header + name + null + type + null + comment + null
	name := []byte("MAIN.test")
	dt := []byte("INT")
	comment := []byte("")

	entry := symbolEntry{
		IGroup:        0x4020,
		IOffs:         0,
		Size:          2,
		DataType:      0,
		Flags:         0,
		NameLength:    uint16(len(name)),
		TypeLength:    uint16(len(dt)),
		CommentLength: uint16(len(comment)),
	}
	// EntryLength = sizeof(symbolEntry[binary]) + name + 1 + dt + 1 + comment + 1
	// binary.Write packs symbolEntry to 30 bytes (6×uint32 + 3×uint16)
	entryLen := 30 + len(name) + 1 + len(dt) + 1 + len(comment) + 1
	entry.EntryLength = uint32(entryLen)

	buf := make([]byte, 0, entryLen)
	b := make([]byte, 30)
	binary.LittleEndian.PutUint32(b[0:], entry.EntryLength)
	binary.LittleEndian.PutUint32(b[4:], entry.IGroup)
	binary.LittleEndian.PutUint32(b[8:], entry.IOffs)
	binary.LittleEndian.PutUint32(b[12:], entry.Size)
	binary.LittleEndian.PutUint32(b[16:], entry.DataType)
	binary.LittleEndian.PutUint32(b[20:], entry.Flags)
	// The last 6 bytes need special packing for uint16 fields
	// Actually symbolEntry is a packed struct; let's use binary.Write
	var entryBuf bytes.Buffer
	if err := binary.Write(&entryBuf, binary.LittleEndian, entry); err != nil {
		t.Fatalf("binary.Write failed: %v", err)
	}
	buf = append(buf, entryBuf.Bytes()...)
	buf = append(buf, name...)
	buf = append(buf, 0) // null terminator
	buf = append(buf, dt...)
	buf = append(buf, 0) // null terminator
	buf = append(buf, comment...)
	buf = append(buf, 0) // null terminator

	symbols, err := parseUploadSymbolInfoSymbols(context.Background(), buf, nil, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(symbols) != 1 {
		t.Fatalf("expected 1 symbol, got %d", len(symbols))
	}
	sym, ok := symbols["main.test"] // internal keys are lowercased
	if !ok {
		t.Fatal("expected symbol 'main.test'")
	}
	if sym.FullName != "MAIN.test" {
		t.Errorf("FullName = %q, want %q (PLC original casing)", sym.FullName, "MAIN.test")
	}
	if sym.DataType != "INT" {
		t.Errorf("DataType = %q, want %q", sym.DataType, "INT")
	}
	if sym.Length != 2 {
		t.Errorf("Length = %d, want 2", sym.Length)
	}
	if sym.Group != 0x4020 {
		t.Errorf("Group = 0x%x, want 0x4020", sym.Group)
	}
}

// Validates: R-CMD-007.
func TestParseUploadSymbolInfoSymbols_TruncatedEntry(t *testing.T) {
	// Only 10 bytes — not enough for a symbolEntry header
	_, err := parseUploadSymbolInfoSymbols(context.Background(), []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, nil, nil)
	if err == nil {
		t.Error("expected error for truncated data")
	}
}

// --- symbolSumAddress ---

// Validates: R-SUM-008.
func TestSymbolSumAddress_PrefersHandleOverDirect(t *testing.T) {
	// Handle-based addressing preferred for sum commands because direct
	// process image addressing (0x4040) fails inside sum reads on some PLCs.
	sym := &symbol{
		Group:  0x4020,
		Offset: 0x1234,
		Handle: 0xABCD,
		Length: 4,
	}
	group, offset := symbolSumAddress(sym)
	if group != uint32(GroupSymbolValueByHandle) {
		t.Errorf("group = 0x%X, want 0x%X (GroupSymbolValueByHandle)", group, uint32(GroupSymbolValueByHandle))
	}
	if offset != 0xABCD {
		t.Errorf("offset = 0x%X, want 0xABCD (handle)", offset)
	}
}

// Validates: R-SUM-008.
func TestSymbolSumAddress_HandleOnlyNoGroup(t *testing.T) {
	// Handle-based when Group is 0
	sym := &symbol{
		Group:  0,
		Offset: 0,
		Handle: 0xABCD,
		Length: 4,
	}
	group, offset := symbolSumAddress(sym)
	if group != uint32(GroupSymbolValueByHandle) {
		t.Errorf("group = 0x%X, want 0x%X (GroupSymbolValueByHandle)", group, uint32(GroupSymbolValueByHandle))
	}
	if offset != 0xABCD {
		t.Errorf("offset = 0x%X, want 0xABCD (handle)", offset)
	}
}

// Validates: R-SUM-008.
func TestSymbolSumAddress_DirectFallbackNoHandle(t *testing.T) {
	// Falls back to direct group/offset when no handle is available
	sym := &symbol{
		Group:  0x4020,
		Offset: 0x0100,
		Handle: 0,
		Length: 2,
	}
	group, offset := symbolSumAddress(sym)
	if group != 0x4020 {
		t.Errorf("group = 0x%X, want 0x4020", group)
	}
	if offset != 0x0100 {
		t.Errorf("offset = 0x%X, want 0x0100", offset)
	}
}

// Validates: R-SUM-008.
func TestSymbolSumAddress_DirectFallbackChildAccumulatesOffset(t *testing.T) {
	// Without handles, child symbols accumulate offsets from parent chain.
	parent := &symbol{
		Group:  0x4040,
		Offset: 0x1000, // absolute offset in PLC memory
		Handle: 0,
		Length: 100,
	}
	child := &symbol{
		Group:  0x4040,
		Offset: 0x0010, // relative offset within parent struct
		Handle: 0,
		Length: 4,
		Parent: parent,
	}
	group, offset := symbolSumAddress(child)
	if group != 0x4040 {
		t.Errorf("group = 0x%X, want 0x4040", group)
	}
	if offset != 0x1010 { // 0x1000 + 0x0010
		t.Errorf("offset = 0x%X, want 0x1010 (parent 0x1000 + child 0x0010)", offset)
	}
}

// Validates: R-SUM-008.
func TestSymbolSumAddress_DirectFallbackNestedChild(t *testing.T) {
	// Deeply nested symbol without handles: grandparent → parent → child
	grandparent := &symbol{
		Group:  0x4040,
		Offset: 0x2000, // absolute
		Handle: 0,
		Length: 200,
	}
	parent := &symbol{
		Group:  0x4040,
		Offset: 0x0080, // relative within grandparent
		Handle: 0,
		Length: 50,
		Parent: grandparent,
	}
	child := &symbol{
		Group:  0x4040,
		Offset: 0x0004, // relative within parent
		Handle: 0,
		Length: 2,
		Parent: parent,
	}
	group, offset := symbolSumAddress(child)
	if group != 0x4040 {
		t.Errorf("group = 0x%X, want 0x4040", group)
	}
	// 0x2000 + 0x0080 + 0x0004 = 0x2084
	if offset != 0x2084 {
		t.Errorf("offset = 0x%X, want 0x2084 (0x2000 + 0x0080 + 0x0004)", offset)
	}
}

// TestAddOffsetDepthCap verifies the recursion cap defends against malformed
// PLC datatype tables that form a self-cycle (forbidden by IEC 61131-3 but
// not enforced over the wire).
// Validates: R-SYM-002.
func TestAddOffsetDepthCap(t *testing.T) {
	// Self-cycle: type "MyStruct" has a child of type "MyStruct". PLCs reject this at compile
	// time; a buggy or malicious target could still send it on the wire.
	cyclic := SymbolUploadDataType{
		DataType: "MyStruct",
		Children: map[string]*SymbolUploadDataType{
			"member": {
				Name:     "member",
				DataType: "MyStruct",
				DatatypeEntry: datatypeEntry{
					Size: 4,
					Offs: 0,
				},
			},
		},
	}
	datatypes := map[string]SymbolUploadDataType{
		"MyStruct": cyclic,
	}

	parent := &symbol{Name: "root", FullName: "root", Length: 4}
	// Should NOT stack-overflow even though the cycle would otherwise recurse
	// indefinitely.
	children := cyclic.addOffset(context.Background(), parent, datatypes, 0x4020, nil)
	if len(children) == 0 {
		t.Fatal("expected at least one child before depth cap fired")
	}
	// The cap fires partway down; depth 256 produces ~256 nested children
	// before the warn-and-return. Sanity check we didn't blow the stack.
}

func TestParseUploadSymbolInfoSymbols_EntryLengthTooShort(t *testing.T) {
	// EntryLength too small: symbolEntry is 30 bytes, NameLength=5, TypeLength=4, CommentLength=0,
	// so 42 bytes are consumed; EntryLength = 10 triggers skip < 0.
	buf := new(bytes.Buffer)
	entry := symbolEntry{
		EntryLength:   10, // intentionally too small
		IGroup:        0x4020,
		IOffs:         0,
		Size:          4,
		DataType:      0,
		Flags:         0,
		NameLength:    5,
		TypeLength:    4,
		CommentLength: 0,
	}
	_ = binary.Write(buf, binary.LittleEndian, entry)
	buf.WriteString("MyVar") // name (5 bytes)
	buf.WriteByte(0)         // null terminator
	buf.WriteString("DINT")  // type (4 bytes)
	buf.WriteByte(0)         // null terminator
	buf.WriteByte(0)         // comment null terminator

	_, err := parseUploadSymbolInfoSymbols(context.Background(), buf.Bytes(), nil, nil)
	if err == nil {
		t.Fatal("expected error for EntryLength shorter than bytes consumed, got nil")
	}
}

// TestAddOffsetChildBaseType: a struct member or array element carries the ADST_
// code from its datatype entry, as addSymbol already does for a top-level symbol.
func TestAddOffsetChildBaseType(t *testing.T) {
	datatypes := map[string]SymbolUploadDataType{
		"ST_Inner": {
			Name:          "ST_Inner",
			DatatypeEntry: datatypeEntry{Size: 4, SubItems: 1, DataType: uint32(ADSTBigType)},
			Children: map[string]*SymbolUploadDataType{
				"nDeep": {Name: "nDeep", DataType: "DINT", DatatypeEntry: datatypeEntry{Size: 4, DataType: uint32(ADSTInt32)}},
			},
		},
	}
	dt := &SymbolUploadDataType{
		Name:          "ST_Outer",
		DatatypeEntry: datatypeEntry{Size: 93, SubItems: 4},
		Children: map[string]*SymbolUploadDataType{
			"bError":   {Name: "bError", DataType: "BOOL", DatatypeEntry: datatypeEntry{Size: 1, Offs: 0, DataType: uint32(ADSTBool)}},
			"sMachine": {Name: "sMachine", DataType: "STRING", DatatypeEntry: datatypeEntry{Size: 81, Offs: 4, DataType: uint32(ADSTString)}},
			"[0]":      {Name: "[0]", DataType: "DINT", DatatypeEntry: datatypeEntry{Size: 4, Offs: 85, DataType: uint32(ADSTInt32)}},
			"stInner":  {Name: "stInner", DataType: "ST_Inner", DatatypeEntry: datatypeEntry{Size: 4, Offs: 89, DataType: uint32(ADSTBigType)}},
		},
	}

	parent := &symbol{Name: "outer", FullName: "MAIN.outer", DataType: "ST_Outer", Length: 93}
	children := dt.addOffset(context.Background(), parent, datatypes, 0x4040, nil)

	want := map[string]ADSDataType{
		"bError":   ADSTBool,
		"sMachine": ADSTString,
		"[0]":      ADSTInt32,
		"stInner":  ADSTBigType,
	}
	for key, wantType := range want {
		child, ok := children[key]
		if !ok {
			t.Fatalf("missing child %q", key)
		}
		if child.BaseType != wantType {
			t.Errorf("child %q BaseType = %d, want %d (%s)", key, child.BaseType, wantType, child.DataType)
		}
	}

	// A grandchild goes through the same path one level down; it must be
	// stamped too, or every member of a nested struct keeps the old behavior.
	deep, ok := children["stInner"].Children["nDeep"]
	if !ok {
		t.Fatal("missing grandchild 'nDeep'")
	}
	if deep.BaseType != ADSTInt32 {
		t.Errorf("grandchild nDeep BaseType = %d, want %d (DINT)", deep.BaseType, ADSTInt32)
	}
}

// TestBaseTypeName_StructMemberWithTableLoaded reproduces 192.168.3.70 (TC2 2.10):
// with the table loaded, members reported "" or BYTE and warned to load the table.
func TestBaseTypeName_StructMemberWithTableLoaded(t *testing.T) {
	logs := &testLogHandler{}
	sess := newViewTestSession()
	sess.logger = slog.New(logs)

	datatypes := map[string]SymbolUploadDataType{
		"ST_Status": {
			Name:          "ST_Status",
			DatatypeEntry: datatypeEntry{Size: 93, SubItems: 3},
			Children: map[string]*SymbolUploadDataType{
				"sMachineName": {Name: "sMachineName", DataType: "STRING", DatatypeEntry: datatypeEntry{Size: 81, Offs: 0, DataType: uint32(ADSTString)}},
				"fSpeed":       {Name: "fSpeed", DataType: "LREAL", DatatypeEntry: datatypeEntry{Size: 8, Offs: 84, DataType: uint32(ADSTReal64)}},
				"bError":       {Name: "bError", DataType: "BOOL", DatatypeEntry: datatypeEntry{Size: 1, Offs: 92, DataType: uint32(ADSTBool)}},
			},
		},
		// The controllers key BOOL to its storage type, which is the lookup
		// that made a BOOL member report BYTE.
		"BOOL": {Name: "BOOL", DataType: "BYTE", DatatypeEntry: datatypeEntry{Size: 1}},
	}
	sess.cache.datatypes = datatypes

	root := addSymbol(context.Background(), symbolUploadSymbol{
		Name:        "MAIN.stStatus",
		DataType:    "ST_Status",
		SymbolEntry: symbolEntry{Size: 93, DataType: uint32(ADSTBigType)},
	}, datatypes, nil)
	sess.cache.symbols[symbolKey(root.FullName)] = root
	addChildren(root, sess.cache.symbols)

	tests := []struct {
		member string
		want   string
	}{
		{member: "MAIN.stStatus.sMachineName", want: "STRING"},
		{member: "MAIN.stStatus.fSpeed", want: "LREAL"},
		{member: "MAIN.stStatus.bError", want: "BOOL"},
	}
	for _, tc := range tests {
		t.Run(tc.member, func(t *testing.T) {
			sym, ok := sess.cache.symbols[symbolKey(tc.member)]
			if !ok {
				t.Fatalf("member %q not in the cache", tc.member)
			}
			if got := sym.view(sess).BaseTypeName(); got != tc.want {
				t.Errorf("BaseTypeName = %q, want %q", got, tc.want)
			}
		})
	}

	if n := logs.countByAttr("code", string(CodeSymbolBaseTypeUnresolved)); n != 0 {
		t.Errorf("warned %d times with the datatype table loaded; the hint asks for the option that is already on", n)
	}
}

// TestBaseTypeName_DeclaredParseableType: TC2 reports no ADST_ code and no table
// entry for DT/DATE/TOD, yet the parser handles those names directly.
func TestBaseTypeName_DeclaredParseableType(t *testing.T) {
	logs := &testLogHandler{}
	sess := newViewTestSession()
	sess.logger = slog.New(logs)

	const name = "MAIN.stStatus.dtLastUpdate"
	sess.cache.symbols[symbolKey(name)] = &symbol{FullName: name, DataType: "DT", Length: 4}

	view := SymbolView{FullName: name, DataType: "DT", Length: 4, conn: sess}
	if got := view.BaseTypeName(); got != "DT" {
		t.Errorf("BaseTypeName = %q, want %q", got, "DT")
	}
	if n := logs.countByAttr("code", string(CodeSymbolBaseTypeUnresolved)); n != 0 {
		t.Errorf("warned %d times about a type the parser resolves by name", n)
	}
}

// cache_test.go — symbolCache tests: R-CACHE-002 (cache.lock guards mutations under -race),
// R-CACHE-003 (epoch bumps on swap, not insert), R-CACHE-007 (duplicate handle release).

// newCacheTestSession builds a minimal Session for cache-only tests: no client or workers, FSM left
// in zero-value Constructed so bumpEpoch and epoch reads work.
func newCacheTestSession() *Session {
	return &Session{
		cache:         &symbolCache{symbols: map[string]*symbol{}, onDemandSymbols: map[string]bool{}},
		notifications: &notificationManager{activeNotifications: make(map[uint32]activeNotification), orphanSeen: make(map[uint32]time.Time)},
		lifecycle:     &sessionLifecycle{},
		logger:        getDefaultLogger(),
	}
}

// TestCacheLock_GuardsMutations drives on-demand resolve (getSymbol inserts) and notification
// dispatch (drivePacket → dispatchSample) concurrently; -race is the oracle, assertions pin
// both did work. Goes red if production cache.lock calls are stripped; other tests also kill that.
// Validates: R-CACHE-002 (race-detector clean cache).
func TestCacheLock_GuardsMutations(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	// Name-aware symbol info so every distinct name resolves to its own symbol.
	srv.onWriteRead(GroupSymbolInfoByNameEx, func(req []byte) []byte {
		name := strings.TrimRight(string(req), "\x00")
		return buildSymbolInfoPayload(name, "INT", "", 0x4040, 0x100, 2, ADSTInt16, 0)
	})
	var nextHandle atomic.Uint32
	srv.onWriteRead(GroupSymbolHandleByName, func(_ []byte) []byte {
		return buildHandlePayload(nextHandle.Add(1))
	})
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode {
		return ReturnCodeNoErrors
	})

	sess, client := newWiredTestSession(t, srv)
	// The helper leaves the notification callback unset; without it drivePacket
	// decodes the packet and dispatches into nothing.
	client.SetNotificationHandler(sess.handleNotification)
	ctx := context.Background()

	// The dispatch side needs one live subscription: resolve its symbol via production getSymbol,
	// then register the handle; seeding activeNotifications is setup, not the access under test.
	const dispatchName = "MAIN.dispatched"
	const dispatchHandle uint32 = 0x0BAD0001
	dispatched, err := sess.getSymbol(ctx, dispatchName)
	if err != nil {
		t.Fatalf("resolving %s: %v", dispatchName, err)
	}
	updates := make(chan *Update, 1)
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[dispatchHandle] = activeNotification{Sym: dispatched, Ch: updates}
	sess.notifications.lock.Unlock()

	sample := make([]byte, 2)
	binary.LittleEndian.PutUint16(sample, 42)
	packet := buildNotificationPacket(dispatchHandle, 0, sample)

	const (
		resolvers   = 8
		dispatchers = 8
		resolves    = 25
		dispatches  = 200
	)

	resolveErrs := make([]error, resolvers*resolves)
	var wg sync.WaitGroup

	// Writers — production on-demand resolve inserts a fresh cache entry.
	for i := 0; i < resolvers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < resolves; j++ {
				name := fmt.Sprintf("MAIN.w%d_%d", id, j)
				sym, err := sess.getSymbol(ctx, name)
				switch {
				case err != nil:
					resolveErrs[id*resolves+j] = err
				case sym == nil || sym.Handle == 0:
					resolveErrs[id*resolves+j] = fmt.Errorf("%s resolved to %+v, want a symbol with a handle", name, sym)
				}
			}
		}(i)
	}

	// Readers — production dispatch reads cache.symbols and parses under cache.lock.
	for i := 0; i < dispatchers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < dispatches; j++ {
				if err := sess.drivePacket(ctx, packet); err != nil {
					t.Errorf("drivePacket: %v", err)
					return
				}
			}
		}()
	}

	// A lock-order inversion between these two families deadlocks rather than
	// races, and a deadlock must report as a failure, not as a package timeout.
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("resolve and dispatch did not finish in 60s: cache.lock/notifications.lock deadlock?")
	}

	for _, err := range resolveErrs {
		if err != nil {
			t.Fatalf("on-demand resolve failed: %v", err)
		}
	}
	sess.cache.lock.Lock()
	cached := len(sess.cache.symbols)
	value, valid := dispatched.Value, dispatched.Valid
	sess.cache.lock.Unlock()
	if want := resolvers*resolves + 1; cached != want {
		t.Errorf("cache.symbols size = %d, want %d", cached, want)
	}
	// Proof the dispatch family reached the parse section, not just the
	// unknown-handle early return.
	if value != "42" || !valid {
		t.Errorf("dispatched symbol Value = %q, Valid = %v; want \"42\", true — dispatch never parsed a sample", value, valid)
	}
}

// TestCacheEpoch_BumpsOnSwapNotInsert confirms the epoch (sessionFSM.epoch) is incremented when
// cache.symbols is REPLACED, not on in-place insert.
// Validates: R-CACHE-003 (generation increments on swap, NOT on insert).
func TestCacheEpoch_BumpsOnSwapNotInsert(t *testing.T) {
	sess := newCacheTestSession()

	// In-place insert (mimicking on-demand getSymbol): epoch unchanged.
	before := sess.epoch()
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey("a")] = &symbol{FullName: "a"}
	sess.cache.lock.Unlock()
	if got := sess.epoch(); got != before {
		t.Errorf("after insert: epoch = %d, want unchanged %d", got, before)
	}

	// Swap (mimicking loadSymbols): bumpEpoch under cache.lock, epoch++.
	sess.cache.lock.Lock()
	sess.cache.symbols = map[string]*symbol{symbolKey("b"): {FullName: "b"}}
	sess.bumpEpoch()
	sess.cache.lock.Unlock()
	if got := sess.epoch(); got != before+1 {
		t.Errorf("after swap: epoch = %d, want %d", got, before+1)
	}

	// Second insert into the new map: still no bump.
	mid := sess.epoch()
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey("c")] = &symbol{FullName: "c"}
	sess.cache.lock.Unlock()
	if got := sess.epoch(); got != mid {
		t.Errorf("after second insert: epoch = %d, want unchanged %d", got, mid)
	}
}

// R-CACHE-008 (never hold cache.lock and notifications.lock together) has no runtime test: it is
// static (notif.go, dispatchSample ordering comments); no one-site mutation breaks it.

// A deadlock reporting as a failure, not a package timeout, is covered by the bounded wg.Wait in
// TestCacheLock_GuardsMutations.

// TestCache_OnDemandResolve_DuplicateHandleReleased: two goroutines call getSymbol for MAIN.x
// concurrently; the loser must observe the winner's cached symbol and release its duplicate handle
// via Write(GroupSymbolReleaseHandle, ...).
// Validates: R-CACHE-007 (concurrent on-demand resolve duplicate-handle release).
func TestCache_OnDemandResolve_DuplicateHandleReleased(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	const fakeHandle uint32 = 0xCAFE0001
	srv.onWriteRead(GroupSymbolInfoByNameEx, func(_ []byte) []byte {
		return buildSymbolInfoPayload(
			"MAIN.x", "INT", "",
			0x4040, 0x100, 2, ADSTInt16, 0)
	})
	srv.onWriteRead(GroupSymbolHandleByName, func(_ []byte) []byte {
		return buildHandlePayload(fakeHandle)
	})
	// Inject a small delay before GetHandleByName so both goroutines pass
	// the cache.lock check, hit the network, and race on commit.
	srv.delayBefore(CommandIDReadWrite, uint32(GroupSymbolHandleByName), 50*time.Millisecond)

	var releases atomic.Int32
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, data []byte) ReturnCode {
		if len(data) == 4 && binary.LittleEndian.Uint32(data) == fakeHandle {
			releases.Add(1)
		}
		return ReturnCodeNoErrors
	})

	sess, _ := newWiredTestSession(t, srv)

	const N = 4
	results := make([]*symbol, N)
	errs := make([]error, N)
	var wg sync.WaitGroup
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sym, err := sess.getSymbol(context.Background(), "MAIN.x")
			results[idx] = sym
			errs[idx] = err
		}(i)
	}
	wg.Wait()

	for i, e := range errs {
		if e != nil {
			t.Fatalf("getSymbol[%d]: %v", i, e)
		}
	}
	// All goroutines must observe the SAME *symbol pointer.
	for i := 1; i < N; i++ {
		if results[i] != results[0] {
			t.Errorf("results[%d] (%p) != results[0] (%p) — duplicate cache entries", i, results[i], results[0])
		}
	}
	// Cache must contain exactly one entry for MAIN.x.
	sess.cache.lock.Lock()
	got := len(sess.cache.symbols)
	sess.cache.lock.Unlock()
	if got != 1 {
		t.Errorf("cache.symbols size = %d, want 1", got)
	}
	// At least one duplicate must be released: the TOCTOU loser releases its handle. With N=4 and
	// a 50ms delay one wins and 3 release; >=1 keeps it robust to scheduler variation.
	if rel := releases.Load(); rel < 1 {
		t.Errorf("ReleaseHandle calls = %d, want at least 1 (duplicate-handle release path)", rel)
	}
}
