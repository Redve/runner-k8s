package k8s

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path"
	"strings"

	"runner-k8s/internal/engine"
)

// copyInScript extracts a tar stream from stdin into $1, creating it first.
// -o: never try to restore ownership (job Pods are not root).
const copyInScript = `B=` + busybox + `
$B mkdir -p "$1" && exec $B tar -x -o -f - -C "$1"`

// copyOutScript archives $1 (file or directory) to stdout, with the entry
// named after its base name, like docker cp. Exit code 3 means "not found".
const copyOutScript = `B=` + busybox + `
[ -e "$1" ] || [ -L "$1" ] || exit 3
exec $B tar -c -f - -C "$($B dirname "$1")" "$($B basename "$1")"`

const exitNotFound = 3

// maxCopyStderr bounds the tar diagnostics kept for error messages.
const maxCopyStderr = 4096

func (e *Engine) CopyIn(ctx context.Context, id, dest string, r io.Reader) error {
	ns, name, err := parseEnvID(id)
	if err != nil {
		return err
	}
	if !path.IsAbs(dest) {
		return fmt.Errorf("dest_path %q must be absolute: %w", dest, engine.ErrInvalidArgument)
	}
	if _, err := e.getPod(ctx, ns, name); err != nil {
		return err
	}
	defer e.begin(id)()

	var errOut bytes.Buffer
	err = e.exec.Exec(ctx, ns, name, jobContainer,
		[]string{busybox, "sh", "-c", copyInScript, "runner-k8s-copyin", path.Clean(dest)},
		r, io.Discard, &limitedWriter{w: &errOut, n: maxCopyStderr})
	return copyError(ctx, "extract into "+dest, err, errOut.String())
}

func (e *Engine) CopyOut(ctx context.Context, id, src string, w io.Writer) error {
	ns, name, err := parseEnvID(id)
	if err != nil {
		return err
	}
	if !path.IsAbs(src) {
		return fmt.Errorf("src_path %q must be absolute: %w", src, engine.ErrInvalidArgument)
	}
	if _, err := e.getPod(ctx, ns, name); err != nil {
		return err
	}
	defer e.begin(id)()

	var errOut bytes.Buffer
	err = e.exec.Exec(ctx, ns, name, jobContainer,
		[]string{busybox, "sh", "-c", copyOutScript, "runner-k8s-copyout", path.Clean(src)},
		nil, w, &limitedWriter{w: &errOut, n: maxCopyStderr})
	if code, ok := exitCode(err); ok && code == exitNotFound {
		return fmt.Errorf("%s: %w", src, engine.ErrNotFound)
	}
	return copyError(ctx, "archive "+src, err, errOut.String())
}

// copyError turns a tar exec result into an error, preferring tar's own
// diagnostics.
func copyError(ctx context.Context, op string, err error, stderr string) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("%s: %w", op, ctx.Err())
	}
	msg := strings.TrimSpace(stderr)
	if code, ok := exitCode(err); ok {
		if msg == "" {
			msg = fmt.Sprintf("tar exited with code %d", code)
		}
		return fmt.Errorf("%s: %s", op, msg)
	}
	if msg != "" {
		return fmt.Errorf("%s: %w (%s)", op, err, msg)
	}
	return fmt.Errorf("%s: %w", op, err)
}
