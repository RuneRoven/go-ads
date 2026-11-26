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
	msg := fmt.Sprintf("%s (%s)", catalogue[e.Code].doc, e.Code)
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
// sentinel errors the catalogue maps to that code.
func (e *Error) Is(target error) bool {
	switch t := target.(type) {
	case Code:
		return t == e.Code
	case *Error:
		return t.Code == e.Code
	default:
	}
	for _, s := range catalogue[e.Code].sentinels {
		if target == s {
			return true
		}
	}
	return false
}

// newError builds an *Error for code, with the category the catalogue gives it.
func newError(code Code, op string, err error) *Error {
	return &Error{Code: code, Category: categoryOf(code, err), Op: op, Err: err}
}

// categoryOf is the code's category, or for a code that carries a PLC answer
// the category of that answer's return code.
func categoryOf(code Code, err error) Category {
	def := catalogue[code]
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
