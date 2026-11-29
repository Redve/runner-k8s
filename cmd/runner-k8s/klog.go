package main

import (
	"context"
	"log/slog"
	"strings"
)

// quietClosedConns demotes client-go's "use of closed network connection"
// errors to debug. client-go reports them whenever an exec stream is torn
// down, which this plugin does on purpose for every cancelled step.
type quietClosedConns struct{ slog.Handler }

func (h quietClosedConns) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError && isClosedConn(r) {
		r2 := slog.NewRecord(r.Time, slog.LevelDebug, r.Message, r.PC)
		r.Attrs(func(a slog.Attr) bool { r2.AddAttrs(a); return true })
		if !h.Enabled(ctx, slog.LevelDebug) {
			return nil
		}
		return h.Handler.Handle(ctx, r2)
	}
	return h.Handler.Handle(ctx, r)
}

func (h quietClosedConns) WithAttrs(as []slog.Attr) slog.Handler {
	return quietClosedConns{h.Handler.WithAttrs(as)}
}

func (h quietClosedConns) WithGroup(name string) slog.Handler {
	return quietClosedConns{h.Handler.WithGroup(name)}
}

func isClosedConn(r slog.Record) bool {
	found := false
	r.Attrs(func(a slog.Attr) bool {
		if strings.Contains(a.Value.String(), "use of closed network connection") {
			found = true
			return false
		}
		return true
	})
	return found
}
