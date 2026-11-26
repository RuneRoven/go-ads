package ads

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"time"
)

// logCode writes one record carrying code and its category, the PLC's return
// code when err holds one, and err itself. The record's source is the caller.
func logCode(ctx context.Context, lg *slog.Logger, level slog.Level, code Code, err error, msg string, args ...any) {
	if !lg.Enabled(ctx, level) {
		return
	}
	var pcs [1]uintptr
	runtime.Callers(2, pcs[:])
	r := slog.NewRecord(time.Now(), level, msg, pcs[0])
	r.AddAttrs(slog.String("code", string(code)), slog.String("category", string(categoryOf(code, err))))
	if rc, ok := returnCodeOf(err); ok {
		r.AddAttrs(slog.String("ads_code", fmt.Sprintf("0x%04X", uint32(rc))))
	}
	if err != nil {
		r.AddAttrs(slog.Any("error", err))
	}
	r.Add(args...)
	_ = lg.Handler().Handle(ctx, r)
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
