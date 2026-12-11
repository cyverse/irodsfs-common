package stagingfs

import (
	"sort"
	"sync"

	"github.com/cockroachdb/errors"
)

// SharedQuota is a GlobalQuota that holds one staging disk limit across many
// StagingFS instances, and frees space in them when that limit is reached.
//
// Each staging area also has its own limit, which it enforces by evicting its
// own data. That alone cannot keep the shared limit: a staging area within its
// own limit has nothing it must give back, however much the others need. So
// when a reservation would cross the shared limit, SharedQuota takes space
// back from the staging areas that hold the most data first, in two passes:
//
//  1. files kept as read cache after their upload, oldest access first;
//  2. pending uploads, synced to iRODS early and then removed.
//
// A local copy is only ever removed once iRODS holds its data, so freeing
// space never loses data; it only costs a later read the trip to iRODS.
//
// A staging area joins when it is created with a SharedQuota as its
// GlobalQuota, and leaves when it is closed.
type SharedQuota struct {
	mu      sync.Mutex
	used    int64
	maxSize int64
	members map[*StagingFS]struct{}

	// reclaimMu runs one reclaim at a time. Requests that reach the limit
	// together would otherwise each free space for the same shortfall.
	reclaimMu sync.Mutex
}

// NewSharedQuota returns a SharedQuota holding all its staging areas to
// maxSize bytes together.
func NewSharedQuota(maxSize int64) *SharedQuota {
	return &SharedQuota{
		maxSize: maxSize,
		members: map[*StagingFS]struct{}{},
	}
}

// ReserveSpace charges size bytes, or fails with ErrQuotaExceeded when they
// would cross the limit. It frees nothing: StagingFS asks for that itself.
func (q *SharedQuota) ReserveSpace(size int64) error {
	if size <= 0 {
		return nil
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if q.used+size > q.maxSize {
		return errors.Mark(
			errors.Newf("global staging quota exceeded: used %d + requested %d > max %d", q.used, size, q.maxSize),
			ErrQuotaExceeded,
		)
	}
	q.used += size
	return nil
}

// ReleaseSpace returns size bytes.
func (q *SharedQuota) ReleaseSpace(size int64) {
	if size <= 0 {
		return
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	q.used -= size
	if q.used < 0 {
		q.used = 0
	}
}

// GetUsed returns the bytes charged across all staging areas.
func (q *SharedQuota) GetUsed() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.used
}

// GetMaxSize returns the limit.
func (q *SharedQuota) GetMaxSize() int64 {
	return q.maxSize
}

func (q *SharedQuota) register(sf *StagingFS) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.members[sf] = struct{}{}
}

func (q *SharedQuota) unregister(sf *StagingFS) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.members, sf)
}

// shortfall returns how many bytes must be freed before size more fit.
func (q *SharedQuota) shortfall(size int64) int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.used + size - q.maxSize
}

// membersByUsage returns the staging areas holding the most data first.
func (q *SharedQuota) membersByUsage() []*StagingFS {
	q.mu.Lock()
	members := make([]*StagingFS, 0, len(q.members))
	for sf := range q.members {
		members = append(members, sf)
	}
	q.mu.Unlock()

	usage := make(map[*StagingFS]int64, len(members))
	for _, sf := range members {
		usage[sf] = sf.GetCurrentDataSize()
	}
	sort.SliceStable(members, func(i, j int) bool {
		return usage[members[i]] > usage[members[j]]
	})
	return members
}

// reclaim frees space for size more bytes across the staging areas, taking
// from those that hold the most data first. It reports whether a retry of the
// reservation can succeed: something was freed, or room appeared meanwhile.
//
// It must not be called with any StagingFS lock held: it calls into every
// staging area, the caller's included.
func (q *SharedQuota) reclaim(size int64) bool {
	q.reclaimMu.Lock()
	defer q.reclaimMu.Unlock()

	// Measured after taking reclaimMu, so a reclaim that just ran for another
	// request counts.
	needed := q.shortfall(size)
	if needed <= 0 {
		return true
	}

	members := q.membersByUsage()

	var freed int64
	// Read cache first: dropping it costs only a later download, whereas
	// freeing a pending upload means syncing it before its grace period ends.
	for _, sf := range members {
		if freed >= needed {
			return true
		}
		freed += sf.reclaimCached(needed - freed)
	}
	for _, sf := range members {
		if freed >= needed {
			return true
		}
		freed += sf.reclaimPending(needed - freed)
	}
	return freed > 0
}

// reserveStartupSize charges the data found on disk at startup to the global
// quota. A SharedQuota that is full first frees space in the other staging
// areas, which a session restored after a restart may need.
func (sf *StagingFS) reserveStartupSize() error {
	if sf.globalQuota == nil || sf.currentSize <= 0 {
		return nil
	}

	err := sf.globalQuota.ReserveSpace(sf.currentSize)
	if err != nil {
		if shared, ok := sf.globalQuota.(*SharedQuota); ok && shared.reclaim(sf.currentSize) {
			err = sf.globalQuota.ReserveSpace(sf.currentSize)
		}
	}
	if err != nil {
		return errors.Wrap(err, "global staging quota exceeded at startup")
	}
	return nil
}

// joinSharedQuota makes this staging area one a SharedQuota frees space in.
func (sf *StagingFS) joinSharedQuota() {
	if shared, ok := sf.globalQuota.(*SharedQuota); ok {
		shared.register(sf)
	}
}

// leaveSharedQuota takes this staging area out of its SharedQuota and waits
// for a reclaim already running against it to finish.
func (sf *StagingFS) leaveSharedQuota() {
	if shared, ok := sf.globalQuota.(*SharedQuota); ok {
		shared.unregister(sf)
	}

	sf.reclaimGate.Lock()
	sf.closing = true
	sf.reclaimGate.Unlock()
}

// reclaimCached frees up to needed bytes of read cache for a SharedQuota.
func (sf *StagingFS) reclaimCached(needed int64) int64 {
	sf.reclaimGate.RLock()
	defer sf.reclaimGate.RUnlock()
	if sf.closing {
		return 0
	}

	freed := sf.evictCachedOldest(needed)
	if freed > 0 {
		sf.logger.Infof("freed %d bytes of staging read cache for the shared staging quota", freed)
	}
	return freed
}

// reclaimPending frees up to needed bytes for a SharedQuota by syncing
// pending uploads early and removing their local copies.
func (sf *StagingFS) reclaimPending(needed int64) int64 {
	sf.reclaimGate.RLock()
	defer sf.reclaimGate.RUnlock()
	if sf.closing {
		return 0
	}

	freed := sf.forceSyncOldest(needed)
	if freed > 0 {
		sf.logger.Infof("synced and freed %d bytes of staged uploads for the shared staging quota", freed)
	}
	return freed
}
