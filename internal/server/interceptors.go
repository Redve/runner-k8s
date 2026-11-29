package server

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// UnaryInterceptor recovers panics and logs every call at debug level
// (failures at warn).
func UnaryInterceptor(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		start := time.Now()
		defer func() {
			if r := recover(); r != nil {
				err = panicError(ctx, log, info.FullMethod, r)
			}
			logCall(ctx, log, info.FullMethod, start, err)
		}()
		return handler(ctx, req)
	}
}

// StreamInterceptor is UnaryInterceptor for streaming RPCs.
func StreamInterceptor(log *slog.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		start := time.Now()
		ctx := ss.Context()
		defer func() {
			if r := recover(); r != nil {
				err = panicError(ctx, log, info.FullMethod, r)
			}
			logCall(ctx, log, info.FullMethod, start, err)
		}()
		return handler(srv, ss)
	}
}

func panicError(ctx context.Context, log *slog.Logger, method string, r any) error {
	log.ErrorContext(ctx, "panic in RPC handler", "method", method, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
	return status.Errorf(codes.Internal, "internal error in %s (see plugin logs)", method)
}

func logCall(ctx context.Context, log *slog.Logger, method string, start time.Time, err error) {
	code := status.Code(err)
	attrs := []any{"method", method, "code", code.String(), "duration", time.Since(start).Round(time.Millisecond)}
	switch code {
	case codes.OK, codes.Canceled, codes.NotFound:
		// NotFound is routine: Remove of an environment that is already gone.
		log.DebugContext(ctx, "rpc", attrs...)
	default:
		log.WarnContext(ctx, "rpc failed", append(attrs, "err", status.Convert(err).Message())...)
	}
}
