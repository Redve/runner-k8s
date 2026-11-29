package main

import (
	"log/slog"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type fakeBusy struct{ busy atomic.Bool }

func (f *fakeBusy) Busy(time.Duration) bool { return f.busy.Load() }

var quiet = slog.New(slog.DiscardHandler)

func TestDrainReturnsWhenIdle(t *testing.T) {
	b := &fakeBusy{}
	if drain(quiet, b, make(chan os.Signal), time.Hour, time.Minute, time.Millisecond) {
		t.Fatal("idle engine must not be forced")
	}
}

func TestDrainWaitsForJobs(t *testing.T) {
	b := &fakeBusy{}
	b.busy.Store(true)
	time.AfterFunc(50*time.Millisecond, func() { b.busy.Store(false) })
	start := time.Now()
	if drain(quiet, b, make(chan os.Signal), time.Hour, time.Minute, 5*time.Millisecond) {
		t.Fatal("drain forced although jobs finished")
	}
	if time.Since(start) < 50*time.Millisecond {
		t.Fatal("drain returned before jobs finished")
	}
}

func TestDrainForcedBySecondSignalOrTimeout(t *testing.T) {
	b := &fakeBusy{}
	b.busy.Store(true)
	sigs := make(chan os.Signal, 1)
	sigs <- syscall.SIGTERM
	if !drain(quiet, b, sigs, time.Hour, time.Minute, time.Millisecond) {
		t.Fatal("second signal must force")
	}
	if !drain(quiet, b, make(chan os.Signal), 20*time.Millisecond, time.Minute, time.Millisecond) {
		t.Fatal("timeout must force")
	}
}

func TestIsLoopback(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:1": true, "[::1]:1": true, "localhost:1": true,
		":1": false, "0.0.0.0:1": false, "10.0.0.1:1": false,
	} {
		if got := isLoopback(addr); got != want {
			t.Errorf("%s: %v", addr, got)
		}
	}
}
