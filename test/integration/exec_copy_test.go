//go:build integration

package integration

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"runner-k8s/internal/engine"
	"runner-k8s/internal/k8s"
)

// startedEnv creates and starts an environment for image.
func startedEnv(t *testing.T, e *k8s.Engine, image string) string {
	t.Helper()
	env := create(t, e, engine.CreateSpec{LabelArg: image})
	if _, err := e.Start(ctxFor(t, 3*time.Minute), env.ID, io.Discard); err != nil {
		t.Fatalf("start: %v", err)
	}
	return env.ID
}

type execResult struct {
	code           int
	stdout, stderr string
}

func run(t *testing.T, e *k8s.Engine, id string, spec engine.ExecSpec) execResult {
	t.Helper()
	var so, se bytes.Buffer
	code, err := e.Exec(ctxFor(t, 2*time.Minute), id, spec, &so, &se)
	if err != nil {
		t.Fatalf("exec %q: %v (stderr %q)", spec.Command, err, se.String())
	}
	return execResult{code, so.String(), se.String()}
}

func sh(script string) engine.ExecSpec {
	return engine.ExecSpec{Command: []string{"sh", "-c", script}}
}

// zeroReader yields n deterministic bytes without allocating them.
type patternReader struct{ n, off int64 }

func (r *patternReader) Read(p []byte) (int, error) {
	if r.off >= r.n {
		return 0, io.EOF
	}
	k := min(int64(len(p)), r.n-r.off)
	for i := range k {
		p[i] = byte((r.off + i) % 251)
	}
	r.off += k
	return int(k), nil
}

func patternSHA(n int64) string {
	h := sha256.New()
	_, _ = io.Copy(h, &patternReader{n: n})
	return hex.EncodeToString(h.Sum(nil))
}

func TestExecAndCopy(t *testing.T) {
	t.Parallel()
	e := newEngine(t, nil)
	id := startedEnv(t, e, "docker.io/library/alpine:3.22")

	t.Run("streams and exit code", func(t *testing.T) {
		r := run(t, e, id, sh(`echo out; echo err >&2; exit 7`))
		if r.code != 7 || r.stdout != "out\n" || r.stderr != "err\n" {
			t.Fatalf("%+v", r)
		}
	})

	t.Run("env workdir and quoting", func(t *testing.T) {
		val := "a=b \"quoted\" $dollar `tick`\nsecond line"
		r := run(t, e, id, engine.ExecSpec{
			Command: []string{"sh", "-c", `printf '%s|%s|%s' "$(pwd)" "$TRICKY" "$HOME"`},
			Env:     map[string]string{"TRICKY": val, "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"},
			Workdir: "/workspace/owner/repo/sub dir",
		})
		want := "/workspace/owner/repo/sub dir|" + val + "|/__runner/home"
		if r.code != 0 || r.stdout != want {
			t.Fatalf("got %q, want %q (stderr %q)", r.stdout, want, r.stderr)
		}
	})

	t.Run("missing executable", func(t *testing.T) {
		r := run(t, e, id, engine.ExecSpec{Command: []string{"definitely-not-installed"}})
		if r.code != 127 || !strings.Contains(r.stderr, "definitely-not-installed") {
			t.Fatalf("%+v", r)
		}
	})

	t.Run("large output", func(t *testing.T) {
		const n = 32 << 20
		var so countingWriter
		code, err := e.Exec(ctxFor(t, 2*time.Minute), id, sh(fmt.Sprintf("head -c %d /dev/zero", n)), &so, io.Discard)
		if err != nil || code != 0 || so.n != n {
			t.Fatalf("code=%d err=%v bytes=%d", code, err, so.n)
		}
	})

	t.Run("cancellation kills the process tree", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(2*time.Second, cancel)
		start := time.Now()
		_, err := e.Exec(ctx, id, sh(`sleep 3001 & sleep 3002; echo finished`), io.Discard, io.Discard)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
		if d := time.Since(start); d > 15*time.Second {
			t.Fatalf("cancel took %s", d)
		}
		// The probe itself owns exactly two PID files (.sh and .pid).
		r := run(t, e, id, sh(`ps -o args | grep 'sleep 300[12]' || true; ls /__runner/run | wc -l`))
		if strings.TrimSpace(r.stdout) != "2" {
			t.Fatalf("processes or PID files left behind:\n%s", r.stdout)
		}
	})

	t.Run("copy in", func(t *testing.T) {
		const big = 200 << 20
		longDir := strings.Repeat("deeply-nested-directory/", 6) // > 100 chars: needs PAX or ustar prefix
		files := []struct {
			hdr  tar.Header
			body io.Reader
		}{
			{tar.Header{Name: "workflow/event.json", Mode: 0o644, Size: 2}, strings.NewReader("{}")},
			{tar.Header{Name: "bin/tool.sh", Mode: 0o755, Size: 14}, strings.NewReader("#!/bin/sh\necho")},
			{tar.Header{Name: longDir + "a-file-with-a-rather-long-name-to-exceed-ustar-limits.txt", Mode: 0o644, Size: 4}, strings.NewReader("long")},
			{tar.Header{Name: "unicodé/日本語.txt", Mode: 0o644, Size: 3, Format: tar.FormatPAX}, strings.NewReader("utf")},
			{tar.Header{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "bin/tool.sh"}, nil},
			{tar.Header{Name: "big.bin", Mode: 0o644, Size: big}, &patternReader{n: big}},
		}
		pr, pw := io.Pipe()
		go func() {
			tw := tar.NewWriter(pw)
			for _, f := range files {
				if err := tw.WriteHeader(&f.hdr); err != nil {
					pw.CloseWithError(err)
					return
				}
				if f.body != nil {
					if _, err := io.Copy(tw, f.body); err != nil {
						pw.CloseWithError(err)
						return
					}
				}
			}
			pw.CloseWithError(tw.Close())
		}()
		if err := e.CopyIn(ctxFor(t, 5*time.Minute), id, "/__runner/act/in/", pr); err != nil {
			t.Fatal(err)
		}
		r := run(t, e, id, sh(`cd /__runner/act/in && cat workflow/event.json && echo && ./bin/tool.sh && `+
			`cat "`+longDir+`a-file-with-a-rather-long-name-to-exceed-ustar-limits.txt" && echo && cat "unicodé/日本語.txt" && echo && `+
			`readlink link && sha256sum big.bin | cut -d' ' -f1`))
		want := "{}\n\nlong\nutf\nbin/tool.sh\n" + patternSHA(big) + "\n"
		if r.code != 0 || r.stdout != want {
			t.Fatalf("got %q\nwant %q\nstderr %q", r.stdout, want, r.stderr)
		}
	})

	t.Run("copy out", func(t *testing.T) {
		const big = 64 << 20
		run(t, e, id, sh(fmt.Sprintf(`mkdir -p /tmp/o/sub && echo hi > /tmp/o/sub/f.txt && echo FOO=bar > /tmp/o/env && `+
			`head -c %d /dev/urandom > /tmp/o/big && sha256sum /tmp/o/big | cut -d' ' -f1 > /tmp/o/big.sha`, big)))
		wantBig := strings.TrimSpace(run(t, e, id, sh(`cat /tmp/o/big.sha`)).stdout)

		// A directory: entries are prefixed with its base name, like docker cp.
		pr, pw := io.Pipe()
		go func() { pw.CloseWithError(e.CopyOut(ctxFor(t, 5*time.Minute), id, "/tmp/o", pw)) }()
		got := map[string]string{}
		tr := tar.NewReader(pr)
		for {
			h, err := tr.Next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if h.Typeflag != tar.TypeReg {
				got[h.Name] = "<dir>"
				continue
			}
			hs := sha256.New()
			var small bytes.Buffer
			if _, err := io.Copy(io.MultiWriter(hs, &limitBuf{&small, 64}), tr); err != nil {
				t.Fatal(err)
			}
			if h.Size > 64 {
				got[h.Name] = hex.EncodeToString(hs.Sum(nil))
			} else {
				got[h.Name] = small.String()
			}
		}
		if got["o/sub/f.txt"] != "hi\n" || got["o/env"] != "FOO=bar\n" || got["o/big"] != wantBig {
			t.Fatalf("archive entries: %v", got)
		}

		// A single file: one entry, as the runner's env-file parser expects.
		var buf bytes.Buffer
		if err := e.CopyOut(ctxFor(t, time.Minute), id, "/tmp/o/env", &buf); err != nil {
			t.Fatal(err)
		}
		tr = tar.NewReader(&buf)
		h, err := tr.Next()
		if err != nil || h.Name != "env" {
			t.Fatalf("first entry %v %v", h, err)
		}
		body, _ := io.ReadAll(tr)
		if string(body) != "FOO=bar\n" {
			t.Fatalf("body %q", body)
		}

		if err := e.CopyOut(ctxFor(t, time.Minute), id, "/tmp/nope", io.Discard); !errors.Is(err, engine.ErrNotFound) {
			t.Fatalf("missing path: %v", err)
		}
	})
}

// TestDistrolessExecAndCopy proves exec and copy need nothing from the image.
func TestDistrolessExecAndCopy(t *testing.T) {
	t.Parallel()
	e := newEngine(t, nil)
	id := startedEnv(t, e, "gcr.io/distroless/static-debian12:nonroot")

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	_ = tw.WriteHeader(&tar.Header{Name: "hello.txt", Mode: 0o644, Size: 5})
	_, _ = tw.Write([]byte("hello"))
	_ = tw.Close()
	if err := e.CopyIn(ctxFor(t, time.Minute), id, "/workspace/x", &buf); err != nil {
		t.Fatal(err)
	}
	r := run(t, e, id, engine.ExecSpec{Command: []string{"/__runner/bin/busybox", "cat", "hello.txt"}, Workdir: "/workspace/x"})
	if r.code != 0 || r.stdout != "hello" {
		t.Fatalf("%+v", r)
	}
	var out bytes.Buffer
	if err := e.CopyOut(ctxFor(t, time.Minute), id, "/workspace/x/hello.txt", &out); err != nil {
		t.Fatal(err)
	}
}

type countingWriter struct{ n int64 }

func (c *countingWriter) Write(p []byte) (int, error) { c.n += int64(len(p)); return len(p), nil }

type limitBuf struct {
	b *bytes.Buffer
	n int
}

func (l *limitBuf) Write(p []byte) (int, error) {
	if room := l.n - l.b.Len(); room > 0 {
		l.b.Write(p[:min(len(p), room)])
	}
	return len(p), nil
}
