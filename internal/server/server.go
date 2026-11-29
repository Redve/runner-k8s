// Package server adapts the plugin.v1alpha gRPC service onto an engine.Engine.
// It owns protocol concerns only: message validation, framing of streams,
// per-environment serialisation and error-code mapping.
package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"runner-k8s/internal/engine"
	pb "runner-k8s/internal/proto/pluginv1alpha"
)

// ChunkSize bounds the payload of every streamed message. It matches the
// runner's own chunk size and stays far below its 32 MiB message limit.
const ChunkSize = 256 * 1024

// Server implements pb.BackendPluginServer.
type Server struct {
	pb.UnimplementedBackendPluginServer

	eng   engine.Engine
	log   *slog.Logger
	locks *envLocks
}

var _ pb.BackendPluginServer = (*Server)(nil)

// New returns a server backed by eng.
func New(eng engine.Engine, log *slog.Logger) *Server {
	return &Server{eng: eng, log: log, locks: newEnvLocks()}
}

// Register adds the plugin service to gs.
func (s *Server) Register(gs *grpc.Server) {
	pb.RegisterBackendPluginServer(gs, s)
}

// lock serialises RPCs for one environment, as the proto recommends, so a
// Remove waits for a cancelled stream's handler to finish unwinding.
func (s *Server) lock(ctx context.Context, id string) (func(), error) {
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "environment_id is required")
	}
	unlock, err := s.locks.acquire(ctx, id)
	if err != nil {
		return nil, toStatus(fmt.Errorf("waiting for environment %q: %w", id, err))
	}
	return unlock, nil
}

func (s *Server) Capabilities(context.Context, *pb.CapabilitiesRequest) (*pb.CapabilitiesResponse, error) {
	return &pb.CapabilitiesResponse{Name: s.eng.Name()}, nil
}

func (s *Server) Create(ctx context.Context, req *pb.CreateRequest) (*pb.CreateResponse, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	spec := engine.CreateSpec{
		Name:     req.GetName(),
		Image:    req.GetImage(),
		LabelArg: req.GetLabelArg(),
		CapAdd:   req.GetCapAdd(),
		CapDrop:  req.GetCapDrop(),
		Options:  req.GetBackendOptions(),
	}
	if d := req.GetEnvironmentTimeout(); d != nil {
		if err := d.CheckValid(); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "environment_timeout: %v", err)
		}
		spec.Timeout = d.AsDuration()
	}
	for _, svc := range req.GetServices() {
		spec.Services = append(spec.Services, engine.Service{
			Name:  svc.GetName(),
			Image: svc.GetImage(),
			Env:   svc.GetEnv(),
			Ports: svc.GetPorts(),
		})
	}

	env, err := s.eng.Create(ctx, spec)
	if err != nil {
		return nil, toStatus(fmt.Errorf("create: %w", err))
	}
	s.log.InfoContext(ctx, "environment created", "env", env.ID, "name", spec.Name)
	return &pb.CreateResponse{
		EnvironmentId: env.ID,
		RootPath:      env.Paths.Root,
		ActPath:       env.Paths.Act,
		ToolCachePath: env.Paths.ToolCache,
		TempPath:      env.Paths.Temp,
		Os:            env.OS,
		Arch:          env.Arch,
	}, nil
}

func (s *Server) Start(req *pb.StartRequest, stream grpc.ServerStreamingServer[pb.StartOutput]) error {
	ctx := stream.Context()
	id := req.GetEnvironmentId()
	unlock, err := s.lock(ctx, id)
	if err != nil {
		return err
	}
	defer unlock()

	progress := &chunkWriter{send: func(st pb.DataChunk_Stream, p []byte) error {
		return stream.Send(&pb.StartOutput{Output: &pb.StartOutput_Data{
			Data: &pb.DataChunk{Stream: st, Data: p},
		}})
	}, stream: pb.DataChunk_STDOUT, mu: &sync.Mutex{}}

	imageEnv, err := s.eng.Start(ctx, id, progress)
	if err != nil {
		return toStatus(fmt.Errorf("start: %w", err))
	}
	return stream.Send(&pb.StartOutput{Output: &pb.StartOutput_StartComplete{
		StartComplete: &pb.StartComplete{ImageEnv: imageEnv},
	}})
}

func (s *Server) Exec(req *pb.ExecRequest, stream grpc.ServerStreamingServer[pb.ExecOutput]) error {
	ctx := stream.Context()
	id := req.GetEnvironmentId()
	if len(req.GetCommand()) == 0 {
		return status.Error(codes.InvalidArgument, "command is required")
	}
	unlock, err := s.lock(ctx, id)
	if err != nil {
		return err
	}
	defer unlock()

	// gRPC streams are not safe for concurrent Send; stdout and stderr
	// writers share one mutex.
	mu := &sync.Mutex{}
	send := func(st pb.DataChunk_Stream, p []byte) error {
		return stream.Send(&pb.ExecOutput{Output: &pb.ExecOutput_Data{
			Data: &pb.DataChunk{Stream: st, Data: p},
		}})
	}
	stdout := &chunkWriter{send: send, stream: pb.DataChunk_STDOUT, mu: mu}
	stderr := &chunkWriter{send: send, stream: pb.DataChunk_STDERR, mu: mu}

	code, err := s.eng.Exec(ctx, id, engine.ExecSpec{
		Command: req.GetCommand(),
		Env:     req.GetEnv(),
		User:    req.GetUser(),
		Workdir: req.GetWorkdir(),
	}, stdout, stderr)

	switch {
	case err == nil:
		return stream.Send(&pb.ExecOutput{Output: &pb.ExecOutput_ExecComplete{
			ExecComplete: &pb.ExecComplete{ExitCode: int32(code)}, //nolint:gosec // exit codes fit in int32
		}})
	case ctx.Err() != nil:
		// The runner cancelled or timed out; nobody is listening.
		return toStatus(fmt.Errorf("exec: %w", ctx.Err()))
	case isProtocolError(err):
		return toStatus(fmt.Errorf("exec: %w", err))
	default:
		// The command could not be run: report it in-band as the proto
		// intends, so the runner shows it as a step failure.
		s.log.WarnContext(ctx, "exec failed", "env", id, "err", err)
		return stream.Send(&pb.ExecOutput{Output: &pb.ExecOutput_ExecFailed{
			ExecFailed: &pb.ExecFailed{ErrorMessage: err.Error()},
		}})
	}
}

// isProtocolError reports errors that must surface as gRPC status codes
// rather than as an in-band ExecFailed.
func isProtocolError(err error) bool {
	if _, ok := status.FromError(err); ok {
		return true
	}
	return errors.Is(err, engine.ErrNotFound) ||
		errors.Is(err, engine.ErrInvalidArgument) ||
		errors.Is(err, engine.ErrUnimplemented)
}

func (s *Server) CopyIn(stream grpc.ClientStreamingServer[pb.CopyInChunk, pb.CopyInResponse]) error {
	ctx := stream.Context()
	first, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return status.Error(codes.InvalidArgument, "copyin: empty stream")
	}
	if err != nil {
		return err
	}
	if first.EnvironmentId == nil || first.GetDestPath() == "" {
		return status.Error(codes.InvalidArgument, "copyin: first chunk must set environment_id and dest_path")
	}
	id, dest := first.GetEnvironmentId(), first.GetDestPath()
	unlock, err := s.lock(ctx, id)
	if err != nil {
		return err
	}
	defer unlock()

	// The engine consumes the archive in its own goroutine; Recv stays on the
	// handler goroutine, as gRPC requires.
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := s.eng.CopyIn(ctx, id, dest, pr)
		// Unblock the writer below if the engine stopped reading early.
		_ = pr.CloseWithError(errEngineDone)
		done <- err
	}()

	recvErr := pumpCopyIn(stream, first.GetData(), pw)
	if recvErr != nil {
		_ = pw.CloseWithError(recvErr)
	} else {
		_ = pw.Close()
	}
	engErr := <-done

	switch {
	case engErr != nil:
		return toStatus(fmt.Errorf("copyin to %s: %w", dest, engErr))
	case recvErr != nil:
		return toStatus(fmt.Errorf("copyin to %s: %w", dest, recvErr))
	}
	return stream.SendAndClose(&pb.CopyInResponse{})
}

var errEngineDone = errors.New("engine stopped reading")

// pumpCopyIn writes data and every following chunk into w until the client
// closes the stream. It returns nil on a clean end of stream.
func pumpCopyIn(stream grpc.ClientStreamingServer[pb.CopyInChunk, pb.CopyInResponse], data []byte, w io.Writer) error {
	for {
		if len(data) > 0 {
			if _, err := w.Write(data); err != nil {
				if errors.Is(err, errEngineDone) {
					return nil // the engine's own error explains why
				}
				return err
			}
		}
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if chunk.EnvironmentId != nil || chunk.DestPath != nil {
			return status.Error(codes.InvalidArgument, "copyin: only the first chunk may set environment_id or dest_path")
		}
		data = chunk.GetData()
	}
}

func (s *Server) CopyOut(req *pb.CopyOutRequest, stream grpc.ServerStreamingServer[pb.CopyOutChunk]) error {
	ctx := stream.Context()
	id := req.GetEnvironmentId()
	if req.GetSrcPath() == "" {
		return status.Error(codes.InvalidArgument, "src_path is required")
	}
	unlock, err := s.lock(ctx, id)
	if err != nil {
		return err
	}
	defer unlock()

	bw := bufio.NewWriterSize(sendWriter(func(p []byte) error {
		return stream.Send(&pb.CopyOutChunk{Data: p})
	}), ChunkSize)
	if err := s.eng.CopyOut(ctx, id, req.GetSrcPath(), bw); err != nil {
		return toStatus(fmt.Errorf("copyout %s: %w", req.GetSrcPath(), err))
	}
	if err := bw.Flush(); err != nil {
		return toStatus(fmt.Errorf("copyout %s: %w", req.GetSrcPath(), err))
	}
	return nil
}

func (s *Server) Remove(ctx context.Context, req *pb.RemoveRequest) (*pb.RemoveResponse, error) {
	id := req.GetEnvironmentId()
	unlock, err := s.lock(ctx, id)
	if err != nil {
		return nil, err
	}
	defer unlock()

	if err := s.eng.Remove(ctx, id); err != nil {
		return nil, toStatus(fmt.Errorf("remove: %w", err))
	}
	s.log.InfoContext(ctx, "environment removed", "env", id)
	return &pb.RemoveResponse{}, nil
}

// chunkWriter frames writes as DataChunk messages of at most ChunkSize bytes.
type chunkWriter struct {
	send   func(pb.DataChunk_Stream, []byte) error
	stream pb.DataChunk_Stream
	mu     *sync.Mutex
}

func (w *chunkWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for len(p) > 0 {
		c := min(len(p), ChunkSize)
		// Send marshals synchronously, so p may be reused after it returns.
		if err := w.send(w.stream, p[:c]); err != nil {
			return n, err
		}
		n += c
		p = p[c:]
	}
	return n, nil
}

// sendWriter adapts a send function to io.Writer, splitting writes into
// messages of at most ChunkSize bytes. (bufio.Writer passes large writes
// straight through, so it alone does not bound message size.)
type sendWriter func([]byte) error

func (f sendWriter) Write(p []byte) (int, error) {
	n := 0
	for len(p) > 0 {
		c := min(len(p), ChunkSize)
		if err := f(p[:c]); err != nil {
			return n, err
		}
		n += c
		p = p[c:]
	}
	return n, nil
}
