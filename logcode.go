package ads

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"time"
)

// logCode writes one record whose message is the code's catalog text, with the
// code, its category, the PLC's return code and err. Its source is the caller.
func logCode(ctx context.Context, lg *slog.Logger, level slog.Level, code Code, err error, args ...any) {
	if !lg.Enabled(ctx, level) {
		return
	}
	var pcs [1]uintptr
	runtime.Callers(2, pcs[:])
	r := slog.NewRecord(time.Now(), level, codeText(code), pcs[0])
	r.AddAttrs(slog.String("code", string(code)), slog.String("category", string(categoryOf(code, err))))
	if rc, ok := returnCodeOf(err); ok {
		r.AddAttrs(slog.String("ads_code", fmt.Sprintf("0x%04X", uint32(rc))))
	}
	if detail := errDetail(code, err); detail != nil {
		r.AddAttrs(slog.Any("error", detail))
	}
	if h := catalog[code].hint; h != "" {
		r.AddAttrs(slog.String("hint", h))
	}
	r.Add(args...)
	_ = lg.Handler().Handle(ctx, r)
}

// errDetail is err without the part the record already says: an *Error with
// the logged code and no Op adds only its cause.
func errDetail(code Code, err error) error {
	e, ok := err.(*Error) //nolint:errorlint // only the outermost error repeats the record's text
	if ok && e.Code == code && e.Op == "" {
		return e.Err
	}
	return err
}

// codeText is the catalog text of code, or the code itself if it has none.
func codeText(code Code) string {
	if d := catalog[code].doc; d != "" {
		return d
	}
	return string(code)
}

// returnCodeOf finds the PLC's or the router's return code inside err.
func returnCodeOf(err error) (ReturnCode, bool) {
	var rc ReturnCode
	if errors.As(err, &rc) {
		return rc, true
	}
	var ams AMSError
	if errors.As(err, &ams) {
		return ams.Code, true
	}
	return 0, false
}
