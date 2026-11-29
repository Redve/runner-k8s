// Package engine defines the execution backend contract used by the gRPC
// server. It is deliberately free of protobuf and Kubernetes types so that
// backends and the protocol adapter can evolve independently.
package engine

import (
	"context"
	"errors"
	"io"
	"time"
)

// Sentinel errors. Implementations wrap them with %w; the server maps them to
// gRPC status codes.
var (
	// ErrNotFound: the environment ID (or a path inside it) does not exist.
	ErrNotFound = errors.New("not found")
	// ErrInvalidArgument: the request is malformed or uses bad options.
	ErrInvalidArgument = errors.New("invalid argument")
	// ErrUnsupported: the request asks for a feature this backend lacks
	// (e.g. workflow services).
	ErrUnsupported = errors.New("unsupported")
	// ErrStartFailed: the environment cannot become ready (image pull
	// failure, unschedulable, crashed container, ...).
	ErrStartFailed = errors.New("environment failed to start")
	// ErrUnimplemented: the backend does not implement this operation yet.
	ErrUnimplemented = errors.New("not implemented")
)

// Engine runs jobs in isolated execution environments.
//
// The server serialises calls per environment ID, but a Remove may arrive
// right after a cancelled streaming call returns. Every method must return
// promptly once ctx is cancelled.
type Engine interface {
	// Name identifies the backend in runner logs (e.g. "kubernetes").
	Name() string

	// Create provisions an environment without waiting for it to be ready.
	Create(ctx context.Context, spec CreateSpec) (*Environment, error)

	// Start waits for the environment to become ready, writing
	// human-readable progress to progress. It returns the environment
	// variables baked into the image.
	Start(ctx context.Context, id string, progress io.Writer) (imageEnv map[string]string, err error)

	// Exec runs a command to completion and returns its exit code.
	// err is non-nil only when the command could not be run or awaited;
	// a command that ran and failed returns (code, nil). Cancelling ctx
	// must terminate the remote process.
	Exec(ctx context.Context, id string, spec ExecSpec, stdout, stderr io.Writer) (exitCode int, err error)

	// CopyIn extracts the tar stream r into the directory dest, creating
	// it if needed. It must not buffer the whole archive.
	CopyIn(ctx context.Context, id, dest string, r io.Reader) error

	// CopyOut writes a tar archive of src to w. It must not buffer the
	// whole archive.
	CopyOut(ctx context.Context, id, src string, w io.Writer) error

	// Remove tears the environment down. Removing an environment that is
	// already gone is not an error.
	Remove(ctx context.Context, id string) error
}

// CreateSpec describes an environment to provision.
type CreateSpec struct {
	// Name is the runner-assigned handle, unique per job.
	Name string
	// Image is the job's `container:` image; empty when the workflow has none.
	Image string
	// LabelArg is the runs-on label suffix (e.g. "node:22" for
	// "plugin-k8s://node:22").
	LabelArg string
	// CapAdd and CapDrop are advisory Linux capability changes.
	CapAdd  []string
	CapDrop []string
	// Services are workflow `services:` containers.
	Services []Service
	// Options are the backend options from the runner's plugin config.
	Options map[string]string
	// Timeout bounds the environment's lifetime; zero means no limit.
	Timeout time.Duration
}

// Service is a workflow service container.
type Service struct {
	Name  string
	Image string
	Env   map[string]string
	Ports []string
}

// Environment is a created execution environment.
type Environment struct {
	// ID is the handle for later calls.
	ID string
	// Paths is the filesystem layout the runner uses inside the environment.
	Paths Paths
	// OS and Arch populate RUNNER_OS and RUNNER_ARCH (e.g. "Linux", "X64").
	OS   string
	Arch string
}

// Paths is the filesystem layout of an environment.
type Paths struct {
	Root      string // base for workflow files
	Act       string // runner helper binaries and action code
	ToolCache string // RUNNER_TOOL_CACHE
	Temp      string // RUNNER_TEMP
}

// ExecSpec describes a command to run.
type ExecSpec struct {
	// Command is the argv; Command[0] is the executable.
	Command []string
	// Env is the complete set of variables the runner wants set.
	Env map[string]string
	// User is the requested user; empty means the backend default.
	User string
	// Workdir is the working directory; empty means the backend default.
	Workdir string
}
