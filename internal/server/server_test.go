package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"

	"runner-k8s/internal/engine"
	pb "runner-k8s/internal/proto/pluginv1alpha"
)

// fakeEngine records calls; each hook is optional.
type fakeEngine struct {
	mu       sync.Mutex
	created  []engine.CreateSpec
	execs    []engine.ExecSpec
	copiedIn map[string][]byte

	start   func(ctx context.Context, id string, progress io.Writer) (map[string]string, error)
	exec    func(ctx context.Context, id string, spec engine.ExecSpec, stdout, stderr io.Writer) (int, error)
	copyIn  func(ctx context.Context, id, dest string, r io.Reader) error
	copyOut func(ctx context.Context, id, src string, w io.Writer) error
	remove  func(ctx context.Context, id string) error
}

func (f *fakeEngine) Name() string { return "fake" }

func (f *fakeEngine) Create(_ context.Context, spec engine.CreateSpec) (*engine.Environment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created = append(f.created, spec)
	if spec.Name == "bad" {
		return nil, fmt.Errorf("option foo: %w", engine.ErrInvalidArgument)
	}
	return &engine.Environment{
		ID:    "ns/pod-1",
		Paths: engine.Paths{Root: "/r", Act: "/r/act", ToolCache: "/r/tc", Temp: "/r/tmp"},
		OS:    "Linux",
		Arch:  "X64",
	}, nil
}

func (f *fakeEngine) Start(ctx context.Context, id string, progress io.Writer) (map[string]string, error) {
	if f.start != nil {
		return f.start(ctx, id, progress)
	}
	return map[string]string{"PATH": "/bin"}, nil
}

func (f *fakeEngine) Exec(ctx context.Context, id string, spec engine.ExecSpec, stdout, stderr io.Writer) (int, error) {
	f.mu.Lock()
	f.execs = append(f.execs, spec)
	f.mu.Unlock()
	if f.exec != nil {
		return f.exec(ctx, id, spec, stdout, stderr)
	}
	return 0, nil
}

func (f *fakeEngine) CopyIn(ctx context.Context, id, dest string, r io.Reader) error {
	if f.copyIn != nil {
		return f.copyIn(ctx, id, dest, r)
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.copiedIn == nil {
		f.copiedIn = map[string][]byte{}
	}
	f.copiedIn[id+":"+dest] = b
	return nil
}

func (f *fakeEngine) CopyOut(ctx context.Context, id, src string, w io.Writer) error {
	if f.copyOut != nil {
		return f.copyOut(ctx, id, src, w)
	}
	return nil
}

func (f *fakeEngine) Remove(ctx context.Context, id string) error {
	if f.remove != nil {
		return f.remove(ctx, id)
	}
	return nil
}

func newClient(t *testing.T, eng engine.Engine) pb.BackendPluginClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	New(eng, slog.New(slog.DiscardHandler)).Register(gs)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(32<<20)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewBackendPluginClient(conn)
}

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code = %v (%v), want %v", got, err, want)
	}
}

func TestCapabilities(t *testing.T) {
	c := newClient(t, &fakeEngine{})
	resp, err := c.Capabilities(ctxT(t), &pb.CapabilitiesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetName() != "fake" {
		t.Fatalf("name = %q", resp.GetName())
	}
}

func TestCreateMapsRequestAndResponse(t *testing.T) {
	f := &fakeEngine{}
	c := newClient(t, f)
	resp, err := c.Create(ctxT(t), &pb.CreateRequest{
		Name:               "job",
		Image:              "alpine:3",
		LabelArg:           "node:22",
		CapDrop:            []string{"NET_RAW"},
		BackendOptions:     map[string]string{"namespace": "jobs"},
		EnvironmentTimeout: durationpb.New(90 * time.Minute),
		Services:           []*pb.ServiceContainer{{Name: "db", Image: "postgres", Ports: []string{"5432"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetEnvironmentId() != "ns/pod-1" || resp.GetActPath() != "/r/act" || resp.GetTempPath() != "/r/tmp" ||
		resp.GetToolCachePath() != "/r/tc" || resp.GetRootPath() != "/r" || resp.GetOs() != "Linux" || resp.GetArch() != "X64" {
		t.Fatalf("unexpected response %v", resp)
	}
	got := f.created[0]
	if got.Image != "alpine:3" || got.LabelArg != "node:22" || got.Timeout != 90*time.Minute ||
		got.Options["namespace"] != "jobs" || len(got.Services) != 1 || got.Services[0].Ports[0] != "5432" ||
		got.CapDrop[0] != "NET_RAW" {
		t.Fatalf("unexpected spec %+v", got)
	}
}

func TestCreateErrors(t *testing.T) {
	c := newClient(t, &fakeEngine{})
	_, err := c.Create(ctxT(t), &pb.CreateRequest{})
	wantCode(t, err, codes.InvalidArgument)
	_, err = c.Create(ctxT(t), &pb.CreateRequest{Name: "bad"})
	wantCode(t, err, codes.InvalidArgument)
	if !strings.Contains(err.Error(), "option foo") {
		t.Fatalf("message lost: %v", err)
	}
}

func TestStartStreamsProgressThenComplete(t *testing.T) {
	f := &fakeEngine{start: func(_ context.Context, _ string, p io.Writer) (map[string]string, error) {
		_, _ = io.WriteString(p, "pulling\n")
		return map[string]string{"HOME": "/root"}, nil
	}}
	c := newClient(t, f)
	st, err := c.Start(ctxT(t), &pb.StartRequest{EnvironmentId: "e"})
	if err != nil {
		t.Fatal(err)
	}
	m1, err := st.Recv()
	if err != nil || string(m1.GetData().GetData()) != "pulling\n" {
		t.Fatalf("first message %v, %v", m1, err)
	}
	m2, err := st.Recv()
	if err != nil || m2.GetStartComplete().GetImageEnv()["HOME"] != "/root" {
		t.Fatalf("second message %v, %v", m2, err)
	}
	if _, err := st.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestStartFailureIsFailedPrecondition(t *testing.T) {
	f := &fakeEngine{start: func(context.Context, string, io.Writer) (map[string]string, error) {
		return nil, fmt.Errorf("ImagePullBackOff: nope: %w", engine.ErrStartFailed)
	}}
	st, err := newClient(t, f).Start(ctxT(t), &pb.StartRequest{EnvironmentId: "e"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = st.Recv()
	wantCode(t, err, codes.FailedPrecondition)
}

// collectExec drains an Exec stream.
func collectExec(t *testing.T, st grpc.ServerStreamingClient[pb.ExecOutput]) (stdout, stderr string, last *pb.ExecOutput, err error) {
	t.Helper()
	var o, e strings.Builder
	for {
		m, rerr := st.Recv()
		if errors.Is(rerr, io.EOF) {
			return o.String(), e.String(), last, nil
		}
		if rerr != nil {
			return o.String(), e.String(), last, rerr
		}
		if d := m.GetData(); d != nil {
			if d.GetStream() == pb.DataChunk_STDERR {
				e.Write(d.GetData())
			} else {
				o.Write(d.GetData())
			}
			continue
		}
		last = m
	}
}

func TestExecStreamsAndReportsExitCode(t *testing.T) {
	f := &fakeEngine{exec: func(_ context.Context, _ string, _ engine.ExecSpec, so, se io.Writer) (int, error) {
		_, _ = io.WriteString(so, "out")
		_, _ = io.WriteString(se, "err")
		return 3, nil
	}}
	c := newClient(t, f)
	user := "root"
	st, err := c.Exec(ctxT(t), &pb.ExecRequest{
		EnvironmentId: "e", Command: []string{"sh", "-c", "x"},
		Env: map[string]string{"A": "1"}, User: &user, Workdir: "/w",
	})
	if err != nil {
		t.Fatal(err)
	}
	so, se, last, err := collectExec(t, st)
	if err != nil {
		t.Fatal(err)
	}
	if so != "out" || se != "err" {
		t.Fatalf("stdout %q stderr %q", so, se)
	}
	if last.GetExecComplete() == nil || last.GetExecComplete().GetExitCode() != 3 {
		t.Fatalf("last = %v", last)
	}
	spec := f.execs[0]
	if spec.User != "root" || spec.Workdir != "/w" || spec.Env["A"] != "1" || spec.Command[2] != "x" {
		t.Fatalf("spec %+v", spec)
	}
}

func TestExecLargeWriteIsChunked(t *testing.T) {
	big := bytes.Repeat([]byte("x"), 3*ChunkSize+7)
	f := &fakeEngine{exec: func(_ context.Context, _ string, _ engine.ExecSpec, so, _ io.Writer) (int, error) {
		_, err := so.Write(big)
		return 0, err
	}}
	st, err := newClient(t, f).Exec(ctxT(t), &pb.ExecRequest{EnvironmentId: "e", Command: []string{"x"}})
	if err != nil {
		t.Fatal(err)
	}
	var total, msgs int
	for {
		m, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if d := m.GetData(); d != nil {
			if len(d.GetData()) > ChunkSize {
				t.Fatalf("chunk of %d bytes", len(d.GetData()))
			}
			total += len(d.GetData())
			msgs++
		}
	}
	if total != len(big) || msgs != 4 {
		t.Fatalf("total %d in %d messages", total, msgs)
	}
}

func TestExecErrors(t *testing.T) {
	f := &fakeEngine{exec: func(_ context.Context, id string, _ engine.ExecSpec, _, _ io.Writer) (int, error) {
		if id == "missing" {
			return 0, fmt.Errorf("pod gone: %w", engine.ErrNotFound)
		}
		return 0, errors.New("container not running")
	}}
	c := newClient(t, f)

	_, err := c.Exec(ctxT(t), &pb.ExecRequest{EnvironmentId: "e"})
	if err == nil { // server-stream errors surface on Recv
		st, _ := c.Exec(ctxT(t), &pb.ExecRequest{EnvironmentId: "e"})
		_, _, _, err = collectExec(t, st)
	}
	wantCode(t, err, codes.InvalidArgument)

	st, err := c.Exec(ctxT(t), &pb.ExecRequest{EnvironmentId: "missing", Command: []string{"x"}})
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, err = collectExec(t, st)
	wantCode(t, err, codes.NotFound)

	st, err = c.Exec(ctxT(t), &pb.ExecRequest{EnvironmentId: "e", Command: []string{"x"}})
	if err != nil {
		t.Fatal(err)
	}
	_, _, last, err := collectExec(t, st)
	if err != nil {
		t.Fatal(err)
	}
	if last.GetExecFailed().GetErrorMessage() != "container not running" {
		t.Fatalf("last = %v", last)
	}
}

func TestExecCancellationReachesEngineAndRemoveWaits(t *testing.T) {
	running := make(chan struct{})
	execDone := make(chan struct{})
	removed := make(chan time.Time, 1)
	var execReturned time.Time
	f := &fakeEngine{
		exec: func(ctx context.Context, _ string, _ engine.ExecSpec, _, _ io.Writer) (int, error) {
			close(running)
			<-ctx.Done()
			time.Sleep(100 * time.Millisecond) // simulate killing the remote process
			execReturned = time.Now()
			close(execDone)
			return 0, ctx.Err()
		},
		remove: func(context.Context, string) error {
			removed <- time.Now()
			return nil
		},
	}
	c := newClient(t, f)
	ectx, cancel := context.WithCancel(ctxT(t))
	st, err := c.Exec(ectx, &pb.ExecRequest{EnvironmentId: "e", Command: []string{"sleep"}})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = st.Recv() }()
	<-running
	cancel()

	// The runner may call Remove immediately; it must wait for Exec's handler.
	if _, err := c.Remove(ctxT(t), &pb.RemoveRequest{EnvironmentId: "e"}); err != nil {
		t.Fatal(err)
	}
	<-execDone
	if at := <-removed; at.Before(execReturned) {
		t.Fatal("Remove ran while Exec was still unwinding")
	}
}

func TestCopyInStreamsAllChunks(t *testing.T) {
	f := &fakeEngine{}
	c := newClient(t, f)
	st, err := c.CopyIn(ctxT(t))
	if err != nil {
		t.Fatal(err)
	}
	id, dest := "e", "/r/act/"
	if err := st.Send(&pb.CopyInChunk{EnvironmentId: &id, DestPath: &dest, Data: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"b", "", "c"} {
		if err := st.Send(&pb.CopyInChunk{Data: []byte(s)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.CloseAndRecv(); err != nil {
		t.Fatal(err)
	}
	if got := string(f.copiedIn["e:/r/act/"]); got != "abc" {
		t.Fatalf("copied %q", got)
	}
}

func TestCopyInValidation(t *testing.T) {
	c := newClient(t, &fakeEngine{})
	id, dest := "e", "/d"

	// Missing dest on the first chunk.
	st, _ := c.CopyIn(ctxT(t))
	_ = st.Send(&pb.CopyInChunk{EnvironmentId: &id})
	_, err := st.CloseAndRecv()
	wantCode(t, err, codes.InvalidArgument)

	// Header repeated on a later chunk.
	st, _ = c.CopyIn(ctxT(t))
	_ = st.Send(&pb.CopyInChunk{EnvironmentId: &id, DestPath: &dest})
	_ = st.Send(&pb.CopyInChunk{EnvironmentId: &id, Data: []byte("x")})
	_, err = st.CloseAndRecv()
	wantCode(t, err, codes.InvalidArgument)

	// Empty stream.
	st, _ = c.CopyIn(ctxT(t))
	_, err = st.CloseAndRecv()
	wantCode(t, err, codes.InvalidArgument)
}

func TestCopyInEngineFailsEarly(t *testing.T) {
	f := &fakeEngine{copyIn: func(_ context.Context, _, _ string, r io.Reader) error {
		buf := make([]byte, 1)
		_, _ = r.Read(buf)
		return fmt.Errorf("tar: bad header: %w", engine.ErrInvalidArgument)
	}}
	c := newClient(t, f)
	st, err := c.CopyIn(ctxT(t))
	if err != nil {
		t.Fatal(err)
	}
	id, dest := "e", "/d"
	_ = st.Send(&pb.CopyInChunk{EnvironmentId: &id, DestPath: &dest})
	for range 50 {
		if st.Send(&pb.CopyInChunk{Data: bytes.Repeat([]byte("y"), 64<<10)}) != nil {
			break
		}
	}
	_, err = st.CloseAndRecv()
	wantCode(t, err, codes.InvalidArgument)
	if !strings.Contains(err.Error(), "bad header") {
		t.Fatalf("message lost: %v", err)
	}
}

func TestCopyOutChunksOutput(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789"), ChunkSize/4) // 2.5 chunks
	f := &fakeEngine{copyOut: func(_ context.Context, _, src string, w io.Writer) error {
		if src == "/missing" {
			return fmt.Errorf("stat %s: %w", src, engine.ErrNotFound)
		}
		// Mix small and oversized writes.
		if _, err := w.Write(payload[:10]); err != nil {
			return err
		}
		_, err := w.Write(payload[10:])
		return err
	}}
	c := newClient(t, f)
	st, err := c.CopyOut(ctxT(t), &pb.CopyOutRequest{EnvironmentId: "e", SrcPath: "/x"})
	if err != nil {
		t.Fatal(err)
	}
	var got []byte
	for {
		m, err := st.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(m.GetData()) > ChunkSize {
			t.Fatalf("chunk of %d bytes", len(m.GetData()))
		}
		got = append(got, m.GetData()...)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("got %d bytes, want %d", len(got), len(payload))
	}

	st, err = c.CopyOut(ctxT(t), &pb.CopyOutRequest{EnvironmentId: "e", SrcPath: "/missing"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = st.Recv()
	wantCode(t, err, codes.NotFound)
}

func TestRemove(t *testing.T) {
	c := newClient(t, &fakeEngine{})
	_, err := c.Remove(ctxT(t), &pb.RemoveRequest{})
	wantCode(t, err, codes.InvalidArgument)
	if _, err := c.Remove(ctxT(t), &pb.RemoveRequest{EnvironmentId: "e"}); err != nil {
		t.Fatal(err)
	}
}

func TestCodeFor(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want codes.Code
	}{
		{fmt.Errorf("x: %w", engine.ErrNotFound), codes.NotFound},
		{fmt.Errorf("x: %w", engine.ErrUnsupported), codes.InvalidArgument},
		{fmt.Errorf("x: %w", engine.ErrUnimplemented), codes.Unimplemented},
		{fmt.Errorf("x: %w", context.Canceled), codes.Canceled},
		{errors.New("boom"), codes.Internal},
	} {
		if got := status.Code(toStatus(tc.err)); got != tc.want {
			t.Errorf("%v: got %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestEnvLocks(t *testing.T) {
	l := newEnvLocks()
	unlock, err := l.acquire(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := l.acquire(ctx, "a"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second acquire: %v", err)
	}
	other, err := l.acquire(t.Context(), "b")
	if err != nil {
		t.Fatal(err)
	}
	other()
	unlock()
	unlock() // idempotent
	if n := l.size(); n != 0 {
		t.Fatalf("leaked %d lock entries", n)
	}
}

type panicEngine struct{ fakeEngine }

func (*panicEngine) Remove(context.Context, string) error { panic("boom") }

func TestPanicsBecomeInternalErrors(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(
		grpc.ChainUnaryInterceptor(UnaryInterceptor(slog.New(slog.DiscardHandler))),
		grpc.ChainStreamInterceptor(StreamInterceptor(slog.New(slog.DiscardHandler))),
	)
	New(&panicEngine{}, slog.New(slog.DiscardHandler)).Register(gs)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_, err = pb.NewBackendPluginClient(conn).Remove(ctxT(t), &pb.RemoveRequest{EnvironmentId: "e"})
	wantCode(t, err, codes.Internal)
	// The server survives and keeps answering.
	if _, err := pb.NewBackendPluginClient(conn).Capabilities(ctxT(t), &pb.CapabilitiesRequest{}); err != nil {
		t.Fatal(err)
	}
}
