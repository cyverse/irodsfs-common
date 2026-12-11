package stagingfs

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	cockroach_errors "github.com/cockroachdb/errors"
	irodsclient_common "github.com/cyverse/go-irodsclient/irods/common"
)

// uploadCountingStagingClient records the paths it uploaded.
type uploadCountingStagingClient struct {
	MockStagingClient
	mu       sync.Mutex
	uploaded []string
}

func (m *uploadCountingStagingClient) UploadFileParallel(localPath string, irodsPath string, taskNum int, transferCallback irodsclient_common.TransferTrackerCallback) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.uploaded = append(m.uploaded, irodsPath)
	return nil
}

func (m *uploadCountingStagingClient) uploadedPaths() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.uploaded...)
}

func newSharedQuotaMember(t *testing.T, quota *SharedQuota, client StagingClient, maxSize int64) *StagingFS {
	t.Helper()
	sf, err := NewStagingFS(&StagingFSConfig{
		LocalRootPath: t.TempDir(),
		Client:        client,
		MaxDataSize:   maxSize,
		SyncInterval:  time.Hour,
		GracePeriod:   time.Hour,
		GlobalQuota:   quota,
	})
	if err != nil {
		t.Fatalf("Failed to create StagingFS: %v", err)
	}
	t.Cleanup(func() { sf.Close() })
	return sf
}

// stageCachedFile puts a synced file of size bytes in sf's read cache, charged
// to its quota as a real write and upload would leave it.
func stageCachedFile(t *testing.T, sf *StagingFS, path string, size int, accessed time.Time) {
	t.Helper()
	if err := sf.ReserveFileGrowth(path, int64(size)); err != nil {
		t.Fatalf("ReserveFileGrowth(%q) failed: %v", path, err)
	}
	localPath := sf.getLocalDataPath(path)
	if err := os.MkdirAll(filepath.Dir(localPath), 0755); err != nil {
		t.Fatalf("Failed to create cache directory: %v", err)
	}
	if err := os.WriteFile(localPath, make([]byte, size), 0644); err != nil {
		t.Fatalf("Failed to write cached file: %v", err)
	}
	sf.cacheMutex.Lock()
	sf.cachedItems[path] = &StagingMetadata{
		Path:           path,
		Action:         ActionUpload,
		FileState:      StagingFileCached,
		LastAccessedAt: accessed,
	}
	sf.cacheMutex.Unlock()
}

// stagePendingFile writes a file of size bytes whose upload is still queued.
func stagePendingFile(t *testing.T, sf *StagingFS, path string, size int) {
	t.Helper()
	f, err := sf.OpenForWrite(path, false)
	if err != nil {
		t.Fatalf("OpenForWrite(%q) failed: %v", path, err)
	}
	if err := sf.ReserveFileGrowth(path, int64(size)); err != nil {
		t.Fatalf("ReserveFileGrowth(%q) failed: %v", path, err)
	}
	if _, err := f.Write(make([]byte, size)); err != nil {
		t.Fatalf("Write(%q) failed: %v", path, err)
	}
	f.Close()
	sf.ReleaseRef(path)
}

func localCopyExists(sf *StagingFS, path string) bool {
	_, err := os.Stat(sf.getLocalDataPath(path))
	return err == nil
}

func TestSharedQuotaEvictsCacheOfLargestSessionFirst(t *testing.T) {
	const perSession = 4096
	quota := NewSharedQuota(4096)
	large := newSharedQuotaMember(t, quota, &MockStagingClient{}, perSession)
	small := newSharedQuotaMember(t, quota, &MockStagingClient{}, perSession)
	writer := newSharedQuotaMember(t, quota, &MockStagingClient{}, perSession)

	now := time.Now()
	stageCachedFile(t, large, "/large/old.bin", 1024, now.Add(-time.Hour))
	stageCachedFile(t, large, "/large/new.bin", 1024, now)
	stageCachedFile(t, large, "/large/newer.bin", 1024, now.Add(time.Minute))
	stageCachedFile(t, small, "/small/old.bin", 512, now.Add(-2*time.Hour))

	// Every session is within its own limit, so only the shared one is short.
	if err := writer.ReserveFileGrowth("/writer/out.bin", 1024); err != nil {
		t.Fatalf("growth past the shared limit was refused instead of freeing cache: %v", err)
	}

	if localCopyExists(large, "/large/old.bin") {
		t.Fatal("the largest session's least recently used cache file was not evicted")
	}
	if !localCopyExists(large, "/large/new.bin") || !localCopyExists(large, "/large/newer.bin") {
		t.Fatal("more cache was evicted from the largest session than the shortfall needed")
	}
	if !localCopyExists(small, "/small/old.bin") {
		t.Fatal("a smaller session's cache was evicted although the largest session covered the shortfall")
	}
	if used := quota.GetUsed(); used > quota.GetMaxSize() {
		t.Fatalf("shared quota used %d, over its limit %d", used, quota.GetMaxSize())
	}
}

func TestSharedQuotaSyncsPendingUploadsOnlyAfterCacheIsGone(t *testing.T) {
	const perSession = 4096
	quota := NewSharedQuota(3072)
	pendingClient := &uploadCountingStagingClient{}
	pending := newSharedQuotaMember(t, quota, pendingClient, perSession)
	cached := newSharedQuotaMember(t, quota, &MockStagingClient{}, perSession)
	writer := newSharedQuotaMember(t, quota, &MockStagingClient{}, perSession)

	stagePendingFile(t, pending, "/pending/a.bin", 2048)
	stageCachedFile(t, cached, "/cached/a.bin", 512, time.Now())

	// The shortfall (1536) is more than all the read cache (512), so the
	// largest session's pending upload has to be synced and freed too.
	if err := writer.ReserveFileGrowth("/writer/out.bin", 2048); err != nil {
		t.Fatalf("growth past the shared limit was refused: %v", err)
	}

	if localCopyExists(cached, "/cached/a.bin") {
		t.Fatal("read cache was kept while a pending upload was synced early")
	}
	if got := pendingClient.uploadedPaths(); len(got) != 1 || got[0] != "/pending/a.bin" {
		t.Fatalf("uploaded %v, want the pending file synced before its local copy was freed", got)
	}
	if localCopyExists(pending, "/pending/a.bin") {
		t.Fatal("the synced pending upload's local copy was not freed")
	}
}

func TestSharedQuotaFailsWhenNothingCanBeFreed(t *testing.T) {
	const perSession = 4096
	quota := NewSharedQuota(2048)
	holder := newSharedQuotaMember(t, quota, &MockStagingClient{}, perSession)
	writer := newSharedQuotaMember(t, quota, &MockStagingClient{}, perSession)

	// An open write handle keeps its data from being synced or removed.
	const path = "/holder/open.bin"
	f, err := holder.OpenForWrite(path, false)
	if err != nil {
		t.Fatalf("OpenForWrite failed: %v", err)
	}
	defer func() {
		f.Close()
		holder.ReleaseRef(path)
	}()
	if err := holder.ReserveFileGrowth(path, 2048); err != nil {
		t.Fatalf("ReserveFileGrowth failed: %v", err)
	}
	if _, err := f.Write(make([]byte, 2048)); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	if err := writer.ReserveFileGrowth("/writer/out.bin", 1024); !cockroach_errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("growth past a shared limit nothing could free returned %v, want ErrQuotaExceeded", err)
	}
	if !localCopyExists(holder, path) {
		t.Fatal("the open file's unsynced data was removed")
	}
}

func TestEvictionKeepsCachedFileReopenedForWrite(t *testing.T) {
	sf, err := NewStagingFS(&StagingFSConfig{
		LocalRootPath: t.TempDir(),
		Client:        &MockStagingClient{},
		SyncInterval:  time.Hour,
		GracePeriod:   time.Hour,
	})
	if err != nil {
		t.Fatalf("Failed to create StagingFS: %v", err)
	}
	defer sf.Close()

	const path = "/cached.bin"
	stageCachedFile(t, sf, path, 1024, time.Now().Add(-time.Hour))

	// Reopened and written, the cached copy now holds changes iRODS lacks.
	f, err := sf.OpenForReadWrite(path, false)
	if err != nil {
		t.Fatalf("OpenForReadWrite failed: %v", err)
	}
	if _, err := f.WriteAt([]byte("changed"), 0); err != nil {
		t.Fatalf("WriteAt failed: %v", err)
	}

	if freed := sf.evictCachedOldest(1 << 40); freed != 0 {
		t.Fatalf("eviction freed %d bytes of a file open for write", freed)
	}
	if !localCopyExists(sf, path) {
		t.Fatal("eviction removed a file open for write")
	}

	// Closed but not yet uploaded, the change must survive eviction as well.
	f.Close()
	sf.ReleaseRef(path)
	if freed := sf.evictCachedOldest(1 << 40); freed != 0 {
		t.Fatalf("eviction freed %d bytes of a file whose upload is still queued", freed)
	}
	if !localCopyExists(sf, path) {
		t.Fatal("eviction removed a file whose upload is still queued")
	}
}

func TestSharedQuotaClosedMemberIsNotReclaimed(t *testing.T) {
	quota := NewSharedQuota(4096)
	sf, err := NewStagingFS(&StagingFSConfig{
		LocalRootPath: t.TempDir(),
		Client:        &MockStagingClient{},
		MaxDataSize:   4096,
		SyncInterval:  time.Hour,
		GracePeriod:   time.Hour,
		GlobalQuota:   quota,
	})
	if err != nil {
		t.Fatalf("Failed to create StagingFS: %v", err)
	}
	if got := len(quota.membersByUsage()); got != 1 {
		t.Fatalf("shared quota has %d members after create, want 1", got)
	}
	if err := sf.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if got := len(quota.membersByUsage()); got != 0 {
		t.Fatalf("shared quota has %d members after close, want 0", got)
	}
	if freed := sf.reclaimCached(1 << 40); freed != 0 {
		t.Fatalf("a closed staging area freed %d bytes", freed)
	}
}
