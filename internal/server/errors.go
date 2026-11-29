package server

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"runner-k8s/internal/engine"
)

// toStatus converts an engine error into a gRPC status error. The runner shows
// the status message in the job log, so the full wrapped message is kept.
func toStatus(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codeFor(err), err.Error())
}

func codeFor(err error) codes.Code {
	switch {
	case errors.Is(err, engine.ErrNotFound):
		return codes.NotFound
	case errors.Is(err, engine.ErrInvalidArgument), errors.Is(err, engine.ErrUnsupported):
		// The runner only understands NotFound/InvalidArgument specially;
		// unsupported features are a request this backend cannot serve.
		return codes.InvalidArgument
	case errors.Is(err, engine.ErrStartFailed):
		return codes.FailedPrecondition
	case errors.Is(err, engine.ErrUnimplemented):
		return codes.Unimplemented
	case errors.Is(err, context.Canceled):
		return codes.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return codes.DeadlineExceeded
	default:
		// Never Unavailable: the runner reads that as "plugin is gone".
		return codes.Internal
	}
}
