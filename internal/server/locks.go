package server

import (
	"context"
	"sync"
)

// envLocks hands out one exclusive, context-aware lock per environment ID.
// Entries are reference-counted and dropped once nobody holds or waits.
type envLocks struct {
	mu    sync.Mutex
	locks map[string]*envLock
}

type envLock struct {
	sem  chan struct{} // capacity 1; holding the token means holding the lock
	refs int
}

func newEnvLocks() *envLocks {
	return &envLocks{locks: make(map[string]*envLock)}
}

// acquire blocks until the lock for id is held or ctx ends. On success the
// returned func releases it.
func (l *envLocks) acquire(ctx context.Context, id string) (func(), error) {
	l.mu.Lock()
	lk, ok := l.locks[id]
	if !ok {
		lk = &envLock{sem: make(chan struct{}, 1)}
		l.locks[id] = lk
	}
	lk.refs++
	l.mu.Unlock()

	select {
	case lk.sem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() {
				<-lk.sem
				l.unref(id, lk)
			})
		}, nil
	case <-ctx.Done():
		l.unref(id, lk)
		return nil, ctx.Err()
	}
}

func (l *envLocks) unref(id string, lk *envLock) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lk.refs--
	if lk.refs == 0 {
		delete(l.locks, id)
	}
}

// size reports the number of tracked IDs (for tests).
func (l *envLocks) size() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.locks)
}
