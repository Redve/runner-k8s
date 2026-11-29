package main

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseListen(t *testing.T) {
	for _, tc := range []struct {
		in      string
		want    listenAddr
		wantErr bool
	}{
		{in: "unix:///run/x.sock", want: listenAddr{"unix", "/run/x.sock"}},
		{in: "tcp://127.0.0.1:9000", want: listenAddr{"tcp", "127.0.0.1:9000"}},
		{in: ":9000", want: listenAddr{"tcp", ":9000"}},
		{in: "unix://relative.sock", wantErr: true},
		{in: "unix://", wantErr: true},
		{in: "http://x:1", wantErr: true},
		{in: "nohostport", wantErr: true},
	} {
		got, err := parseListen(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("%q: err = %v", tc.in, err)
			continue
		}
		if !tc.wantErr && got != tc.want {
			t.Errorf("%q: got %+v, want %+v", tc.in, got, tc.want)
		}
	}
}

func TestListenUnixReplacesStaleSocket(t *testing.T) {
	// Short path: macOS limits socket paths to 104 bytes.
	dir, err := os.MkdirTemp("", "rk8s")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	a := listenAddr{"unix", filepath.Join(dir, "sub", "p.sock")}

	l1, err := listen(a, 0o660)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a crash: the socket file is left behind.
	if ul, ok := l1.(interface{ SetUnlinkOnClose(bool) }); ok {
		ul.SetUnlinkOnClose(false)
	}
	_ = l1.Close()

	l2, err := listen(a, 0o660)
	if err != nil {
		t.Fatalf("relisten: %v", err)
	}
	defer func() { _ = l2.Close() }()
	fi, err := os.Stat(a.address)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o660 {
		t.Fatalf("mode %v", fi.Mode().Perm())
	}
}

func TestListenRefusesNonSocket(t *testing.T) {
	p := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(p, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := listen(listenAddr{"unix", p}, 0o660); err == nil {
		t.Fatal("expected error for regular file")
	}
}

func TestQuietClosedConns(t *testing.T) {
	var buf bytes.Buffer
	h := quietClosedConns{slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})}
	l := slog.New(h).With("component", "client-go")
	l.Error("Copying stdout failed", "err", errors.New("read tcp: use of closed network connection"))
	if buf.Len() != 0 {
		t.Fatalf("closed-connection error not demoted: %s", buf.String())
	}
	l.Error("real failure", "err", errors.New("connection refused"))
	if !strings.Contains(buf.String(), "level=ERROR") {
		t.Fatalf("other errors must stay errors: %s", buf.String())
	}
}
