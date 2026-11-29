package main

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
)

// listenAddr is a parsed --listen value.
type listenAddr struct {
	network string // "tcp" or "unix"
	address string // host:port or socket path
}

// parseListen accepts "unix:///abs/path", "tcp://host:port" or "host:port".
func parseListen(s string) (listenAddr, error) {
	switch {
	case strings.HasPrefix(s, "unix://"):
		p := strings.TrimPrefix(s, "unix://")
		if p == "" || !filepath.IsAbs(p) {
			return listenAddr{}, fmt.Errorf("unix socket path must be absolute: %q", s)
		}
		return listenAddr{network: "unix", address: p}, nil
	case strings.HasPrefix(s, "tcp://"):
		s = strings.TrimPrefix(s, "tcp://")
	case strings.Contains(s, "://"):
		return listenAddr{}, fmt.Errorf("unsupported listen scheme in %q (want unix:// or tcp://)", s)
	}
	if _, _, err := net.SplitHostPort(s); err != nil {
		return listenAddr{}, fmt.Errorf("invalid tcp listen address %q: %w", s, err)
	}
	return listenAddr{network: "tcp", address: s}, nil
}

func (a listenAddr) String() string { return a.network + "://" + a.address }

// listen opens the listener. For UNIX sockets it removes a stale socket left
// by a previous run and applies mode, so a sidecar running under another UID
// in the same group can connect.
func listen(a listenAddr, mode fs.FileMode) (net.Listener, error) {
	if a.network != "unix" {
		return net.Listen(a.network, a.address)
	}
	if fi, err := os.Lstat(a.address); err == nil {
		if fi.Mode()&fs.ModeSocket == 0 {
			return nil, fmt.Errorf("%s exists and is not a socket", a.address)
		}
		if err := os.Remove(a.address); err != nil {
			return nil, fmt.Errorf("remove stale socket: %w", err)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("stat socket: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(a.address), 0o750); err != nil {
		return nil, fmt.Errorf("create socket directory: %w", err)
	}
	l, err := net.Listen("unix", a.address)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(a.address, mode); err != nil {
		_ = l.Close()
		return nil, fmt.Errorf("chmod socket: %w", err)
	}
	return l, nil
}
