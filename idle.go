package main

import (
	"log/slog"
	"sync"
	"time"
)

type idleMonitor struct {
	mu          sync.Mutex
	activeConns int
	idleSince   time.Time
	done        chan struct{}
	closeOnce   sync.Once
	maxIdleTime time.Duration
}

func newIdleMonitor(maxIdleTime time.Duration) *idleMonitor {
	monitor := &idleMonitor{
		idleSince:   time.Now(),
		done:        make(chan struct{}),
		maxIdleTime: maxIdleTime,
	}

	go monitor.checkIdleTimeout()

	return monitor
}

func (im *idleMonitor) Incr() {
	im.mu.Lock()
	defer im.mu.Unlock()
	im.activeConns++
}

func (im *idleMonitor) Decr() {
	im.mu.Lock()
	defer im.mu.Unlock()
	im.activeConns--
	if im.activeConns == 0 {
		im.idleSince = time.Now()
	}
}

func (im *idleMonitor) Done() <-chan struct{} {
	return im.done
}

func (im *idleMonitor) Stop() {
	im.closeOnce.Do(func() {
		close(im.done)
	})
}

func (im *idleMonitor) checkIdleTimeout() {
	timer := time.NewTimer(im.maxIdleTime)
	defer timer.Stop()

	for {
		select {
		case <-im.done:
			return
		case <-timer.C:
			remaining := im.checkIdle()
			if remaining <= 0 {
				return
			}
			timer.Reset(remaining)
		}
	}
}

func (im *idleMonitor) checkIdle() time.Duration {
	im.mu.Lock()
	defer im.mu.Unlock()
	if im.activeConns > 0 {
		return im.maxIdleTime
	}
	remaining := im.maxIdleTime - time.Since(im.idleSince)
	if remaining <= 0 {
		slog.Info("server idle timeout reached, shutting down", "timeout", im.maxIdleTime)
		im.Stop()
	}
	return remaining
}
