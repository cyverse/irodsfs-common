package stagingfs

import (
	"os"
	"testing"
	"time"

	irodsclient_fs "github.com/cyverse/go-irodsclient/fs"
)

// statStagingClient answers the Stat that stamps a read cache, so an uploaded
// file is kept as one.
type statStagingClient struct {
	MockStagingClient
}

func (c *statStagingClient) Stat(path string) (*irodsclient_fs.Entry, error) {
	return &irodsclient_fs.Entry{Path: path, Type: irodsclient_fs.FileEntry, Size: 100, ModifyTime: time.Now()}, nil
}

func stageFileOfSize(t *testing.T, sf *StagingFS, path string, size int) {
	t.Helper()
	if err := sf.Create(path); err != nil {
		t.Fatalf("Create(%q): %v", path, err)
	}
	if err := os.WriteFile(sf.getLocalDataPath(path), make([]byte, size), 0644); err != nil {
		t.Fatal(err)
	}
	sf.setPathSize(path, int64(size))
}

func newPendingSizeTestFS(t *testing.T, dir string) *StagingFS {
	t.Helper()
	sf, err := NewStagingFSWithPersistence(&StagingFSConfig{LocalRootPath: dir, Client: &statStagingClient{}, SyncInterval: time.Hour})
	if err != nil {
		t.Fatalf("failed to create StagingFS: %v", err)
	}
	return sf
}

// A file uploaded by the background sync is kept as a read cache: it leaves
// the pending data, and stays in the data the staging area holds.
func TestPendingDataSizeLeavesOutReadCache(t *testing.T) {
	sf := newPendingSizeTestFS(t, t.TempDir())
	defer sf.Close()
	stageFileOfSize(t, sf, "/zone/a.dat", 100)
	stageFileOfSize(t, sf, "/zone/b.dat", 50)

	if pending, current := sf.GetPendingDataSize(), sf.GetCurrentDataSize(); pending != 150 || current != 150 {
		t.Fatalf("pending %d, current %d before the upload, want 150 and 150", pending, current)
	}

	sf.syncOldItems(0)

	if pending := sf.GetPendingDataSize(); pending != 0 {
		t.Fatalf("pending %d after the upload, want 0", pending)
	}
	if current := sf.GetCurrentDataSize(); current != 150 {
		t.Fatalf("current %d after the upload, want the 150 kept as a read cache", current)
	}
}

// A drain empties a staging area that is going away: the files it uploads are
// removed rather than kept as a read cache, so the disk is freed as it goes.
func TestDrainRemovesUploadedFiles(t *testing.T) {
	sf := newPendingSizeTestFS(t, t.TempDir())
	defer sf.Close()
	stageFileOfSize(t, sf, "/zone/a.dat", 100)

	sf.Drain()

	if current := sf.GetCurrentDataSize(); current != 0 {
		t.Fatalf("current %d after a drain, want 0", current)
	}
	if _, err := os.Stat(sf.getLocalDataPath("/zone/a.dat")); !os.IsNotExist(err) {
		t.Fatalf("the uploaded file is still on disk: %v", err)
	}
	if sf.GetCachedItems()["/zone/a.dat"] != nil {
		t.Fatal("the drained file is listed as a read cache")
	}
}

// After a restart, the sizes of the files left on disk are known by path, so
// the pending data is counted without a stat of every file.
func TestPendingDataSizeAfterRestore(t *testing.T) {
	dir := t.TempDir()
	sf := newPendingSizeTestFS(t, dir)
	stageFileOfSize(t, sf, "/zone/a.dat", 100)
	stageFileOfSize(t, sf, "/zone/b.dat", 30)
	// stop as a crash does: without the sync of Close
	sf.stopOnce.Do(func() { close(sf.stopCh) })
	sf.workerWg.Wait()
	sf.stopSyncErrorNotifier()
	if err := sf.sm.db.Close(); err != nil {
		t.Fatal(err)
	}

	restored := newPendingSizeTestFS(t, dir)
	defer restored.Close()
	if pending, current := restored.GetPendingDataSize(), restored.GetCurrentDataSize(); pending != 130 || current != 130 {
		t.Fatalf("pending %d, current %d after a restore, want 130 and 130", pending, current)
	}
	restored.pathSizesMu.Lock()
	size, tracked := restored.pathSizes["/zone/a.dat"]
	restored.pathSizesMu.Unlock()
	if !tracked || size != 100 {
		t.Fatalf("the size of /zone/a.dat is %d, tracked %v, after a restore, want 100 tracked", size, tracked)
	}
}
