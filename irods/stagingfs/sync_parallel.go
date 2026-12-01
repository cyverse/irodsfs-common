package stagingfs

import (
	"sync"
)

// DefaultMaxSyncConnections is how many iRODS connections the syncs of one
// staging area use at once when StagingFSConfig.MaxSyncConnections is not set.
const DefaultMaxSyncConnections = 10

// syncConnectionLimiter bounds the iRODS connections that the syncs of a
// staging area hold at once. An operation takes as many units as the
// connections its handler opens, and holds them only while the handler runs,
// so the background sync, a drain, a full sync and a quota eviction share one
// budget however many of them run.
type syncConnectionLimiter struct {
	mu       sync.Mutex
	cond     *sync.Cond
	capacity int
	used     int
}

func newSyncConnectionLimiter(capacity int) *syncConnectionLimiter {
	if capacity < 1 {
		capacity = 1
	}
	limiter := &syncConnectionLimiter{capacity: capacity}
	limiter.cond = sync.NewCond(&limiter.mu)
	return limiter
}

// acquire waits until units connections are free and takes them. A request for
// more than the whole budget takes the whole budget. It returns the units
// taken, to be given back to release.
func (l *syncConnectionLimiter) acquire(units int) int {
	if units < 1 {
		units = 1
	}
	if units > l.capacity {
		units = l.capacity
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.used+units > l.capacity {
		l.cond.Wait()
	}
	l.used += units
	return units
}

func (l *syncConnectionLimiter) release(units int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.used -= units
	l.cond.Broadcast()
}

// SetSyncConnectionLimit lets the syncs of this manager run side by side,
// using at most capacity iRODS connections at once. connections tells how many
// an operation's handler opens; nil counts one for every operation. Without a
// limit, operations are synced one at a time.
func (sm *StagingStateManager) SetSyncConnectionLimit(capacity int, connections func(*StagingMetadata) int) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.syncLimiter = newSyncConnectionLimiter(capacity)
	sm.syncConnections = connections
}

// acquireSyncConnections takes the connections the handler of meta opens, and
// returns a function that gives them back. The caller must not hold sm.mu.
func (sm *StagingStateManager) acquireSyncConnections(limiter *syncConnectionLimiter, connections func(*StagingMetadata) int, meta *StagingMetadata) func() {
	if limiter == nil {
		return func() {}
	}
	units := 1
	if connections != nil {
		units = connections(meta)
	}
	units = limiter.acquire(units)
	return func() { limiter.release(units) }
}

// runSyncs calls run for every operation in metas, in order. With a connection
// limit, as many run side by side as the limit has connections; the
// connections themselves are taken by syncCandidate, around the handler. It
// returns when every call has returned.
func (sm *StagingStateManager) runSyncs(metas []*StagingMetadata, run func(*StagingMetadata)) {
	sm.mu.RLock()
	limiter := sm.syncLimiter
	sm.mu.RUnlock()

	workers := 1
	if limiter != nil {
		workers = limiter.capacity
	}
	if workers > len(metas) {
		workers = len(metas)
	}
	if workers <= 1 {
		for _, meta := range metas {
			run(meta)
		}
		return
	}

	queue := make(chan *StagingMetadata)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for meta := range queue {
				run(meta)
			}
		}()
	}
	for _, meta := range metas {
		queue <- meta
	}
	close(queue)
	wg.Wait()
}
