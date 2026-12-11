package stagingfs

import (
	"testing"
	"time"
)

func newCacheTTLStagingFS(t *testing.T, ttl time.Duration) *StagingFS {
	t.Helper()
	sf, err := NewStagingFS(&StagingFSConfig{
		LocalRootPath: t.TempDir(),
		Client:        &MockStagingClient{},
		SyncInterval:  time.Hour,
		GracePeriod:   time.Hour,
		CacheTTL:      ttl,
	})
	if err != nil {
		t.Fatalf("Failed to create StagingFS: %v", err)
	}
	t.Cleanup(func() { sf.Close() })
	return sf
}

func setCachedAt(sf *StagingFS, path string, cachedAt time.Time) {
	sf.cacheMutex.Lock()
	defer sf.cacheMutex.Unlock()
	sf.cachedItems[path].CachedAt = cachedAt
}

func TestCacheTTLRemovesExpiredCacheOnly(t *testing.T) {
	sf := newCacheTTLStagingFS(t, time.Hour)
	now := time.Now()

	stageCachedFile(t, sf, "/expired.bin", 1024, now)
	setCachedAt(sf, "/expired.bin", now.Add(-2*time.Hour))
	stageCachedFile(t, sf, "/fresh.bin", 512, now)
	setCachedAt(sf, "/fresh.bin", now.Add(-time.Minute))

	if freed := sf.evictExpiredCache(now); freed != 1024 {
		t.Fatalf("evictExpiredCache freed %d bytes, want 1024", freed)
	}
	if localCopyExists(sf, "/expired.bin") {
		t.Fatal("a cache file past its TTL was kept")
	}
	if _, cached := sf.GetCachedItems()["/expired.bin"]; cached {
		t.Fatal("the expired cache entry was kept")
	}
	if !localCopyExists(sf, "/fresh.bin") {
		t.Fatal("a cache file within its TTL was removed")
	}
	if size := sf.GetCurrentDataSize(); size != 512 {
		t.Fatalf("tracked size = %d, want 512 after the expired file was removed", size)
	}
}

func TestCacheTTLIsMeasuredFromSyncNotLastAccess(t *testing.T) {
	sf := newCacheTTLStagingFS(t, time.Hour)
	now := time.Now()

	const path = "/read-often.bin"
	stageCachedFile(t, sf, path, 1024, now)
	setCachedAt(sf, path, now.Add(-2*time.Hour))

	// A read past the TTL goes to iRODS, and does not extend the entry's life.
	file, _, found, err := sf.OpenCachedForRead(path)
	if err != nil {
		t.Fatalf("OpenCachedForRead failed: %v", err)
	}
	if found {
		file.Close()
		t.Fatal("OpenCachedForRead served a cache file past its TTL")
	}
	if freed := sf.evictExpiredCache(now); freed != 1024 {
		t.Fatalf("evictExpiredCache freed %d bytes, want 1024", freed)
	}
}

func TestCacheTTLKeepsFileReopenedForWrite(t *testing.T) {
	sf := newCacheTTLStagingFS(t, time.Hour)
	now := time.Now()

	const path = "/reopened.bin"
	stageCachedFile(t, sf, path, 1024, now)
	setCachedAt(sf, path, now.Add(-2*time.Hour))

	f, err := sf.OpenForReadWrite(path, false)
	if err != nil {
		t.Fatalf("OpenForReadWrite failed: %v", err)
	}
	if _, err := f.WriteAt([]byte("changed"), 0); err != nil {
		t.Fatalf("WriteAt failed: %v", err)
	}
	f.Close()
	sf.ReleaseRef(path)

	// The upload of the change is still queued, so the copy must stay.
	if freed := sf.evictExpiredCache(now); freed != 0 {
		t.Fatalf("evictExpiredCache freed %d bytes of a file whose upload is queued", freed)
	}
	if !localCopyExists(sf, path) {
		t.Fatal("an expired cache file holding unsynced changes was removed")
	}
}

func TestCacheTTLZeroKeepsCache(t *testing.T) {
	sf := newCacheTTLStagingFS(t, 0)
	now := time.Now()

	stageCachedFile(t, sf, "/old.bin", 1024, now)
	setCachedAt(sf, "/old.bin", now.Add(-24*365*time.Hour))

	if freed := sf.evictExpiredCache(now); freed != 0 {
		t.Fatalf("evictExpiredCache freed %d bytes with no TTL set", freed)
	}
	if !localCopyExists(sf, "/old.bin") {
		t.Fatal("a cache file was removed with no TTL set")
	}
}
