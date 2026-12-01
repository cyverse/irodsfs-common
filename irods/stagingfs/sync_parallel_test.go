package stagingfs

import (
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	irodsclient_common "github.com/cyverse/go-irodsclient/irods/common"
	irodsclient_types "github.com/cyverse/go-irodsclient/irods/types"
	irodsclient_util "github.com/cyverse/go-irodsclient/irods/util"
)

// connectionCountingStagingClient counts the iRODS connections its uploads
// hold at once, an upload holding one for every task it runs in. Uploads wait
// at a gate until as many as expected run at once, so that the peak a test sees
// does not depend on how fast goroutines start.
type connectionCountingStagingClient struct {
	MockStagingClient
	mu       sync.Mutex
	cond     *sync.Cond
	inUse    int
	peak     int
	gate     int
	uploaded int
}

func newConnectionCountingStagingClient(gate int) *connectionCountingStagingClient {
	client := &connectionCountingStagingClient{gate: gate}
	client.cond = sync.NewCond(&client.mu)
	return client
}

func (c *connectionCountingStagingClient) UploadFileParallel(localPath string, irodsPath string, taskNum int, transferCallback irodsclient_common.TransferTrackerCallback) error {
	info, err := os.Stat(localPath)
	if err != nil {
		return err
	}
	tasks := irodsclient_util.GetMaxNumTasksForParallelTransfer(info.Size())
	if tasks > taskNum {
		tasks = taskNum
	}

	c.mu.Lock()
	c.inUse += tasks
	if c.inUse > c.peak {
		c.peak = c.inUse
	}
	c.cond.Broadcast()
	deadline := time.Now().Add(2 * time.Second)
	for c.peak < c.gate && time.Now().Before(deadline) {
		c.mu.Unlock()
		time.Sleep(time.Millisecond)
		c.mu.Lock()
	}
	c.inUse -= tasks
	c.uploaded++
	c.mu.Unlock()
	return nil
}

func newParallelSyncTestFS(t *testing.T, client StagingClient, maxConnections int) *StagingFS {
	t.Helper()
	sf, err := NewStagingFS(&StagingFSConfig{
		LocalRootPath:      t.TempDir(),
		Client:             client,
		MaxSyncConnections: maxConnections,
		// keep the background worker out of the way of what a test counts
		SyncInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("failed to create StagingFS: %v", err)
	}
	t.Cleanup(func() { _ = sf.Close() })
	return sf
}

func stageFiles(t *testing.T, sf *StagingFS, count int, size int64) {
	t.Helper()
	for i := 0; i < count; i++ {
		path := fmt.Sprintf("/zone/home/user/file-%03d.dat", i)
		if err := sf.Create(path); err != nil {
			t.Fatalf("Create(%q): %v", path, err)
		}
		if size > 0 {
			// sparse, so a large file costs no disk
			if err := os.Truncate(sf.getLocalDataPath(path), size); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// Small files upload in one task each, so ten of them run at once and never
// more.
func TestSyncAllUploadsSmallFilesSideBySideWithinTheLimit(t *testing.T) {
	client := newConnectionCountingStagingClient(DefaultMaxSyncConnections)
	sf := newParallelSyncTestFS(t, client, 0)
	stageFiles(t, sf, 40, 0)

	if err := sf.SyncAll(); err != nil {
		t.Fatalf("SyncAll: %v", err)
	}
	if client.uploaded != 40 {
		t.Fatalf("uploaded %d files, want 40", client.uploaded)
	}
	if client.peak != DefaultMaxSyncConnections {
		t.Fatalf("at most %d connections were in use at once, want %d", client.peak, DefaultMaxSyncConnections)
	}
}

// A large file uploads in four tasks, so only two fit in ten connections.
func TestSyncAllCountsEveryTaskOfALargeUpload(t *testing.T) {
	client := newConnectionCountingStagingClient(8)
	sf := newParallelSyncTestFS(t, client, 10)
	stageFiles(t, sf, 6, 5*irodsclient_util.TransferTaskMinLength)

	if err := sf.SyncAll(); err != nil {
		t.Fatalf("SyncAll: %v", err)
	}
	if client.uploaded != 6 {
		t.Fatalf("uploaded %d files, want 6", client.uploaded)
	}
	if client.peak != 8 {
		t.Fatalf("at most %d connections were in use at once, want two uploads of four", client.peak)
	}
}

// The background sync, which also drains a session's staging area before it is
// released, runs side by side too, and a full sync running at the same time
// shares the same connections.
func TestDrainAndSyncAllShareTheConnectionLimit(t *testing.T) {
	client := newConnectionCountingStagingClient(DefaultMaxSyncConnections)
	sf := newParallelSyncTestFS(t, client, 0)
	stageFiles(t, sf, 60, 0)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		sf.Drain()
	}()
	if err := sf.SyncAll(); err != nil {
		t.Fatalf("SyncAll: %v", err)
	}
	wg.Wait()

	if client.uploaded != 60 {
		t.Fatalf("uploaded %d files, want each of the 60 once", client.uploaded)
	}
	if client.peak != DefaultMaxSyncConnections {
		t.Fatalf("at most %d connections were in use at once, want %d", client.peak, DefaultMaxSyncConnections)
	}
}

// collectionRaceStagingClient refuses the first creation of a collection the
// way iRODS does when another sync created it in between.
type collectionRaceStagingClient struct {
	MockStagingClient
	mu          sync.Mutex
	made        []string
	invalidated []string
	raced       bool
}

func (c *collectionRaceStagingClient) MakeDir(path string, recurse bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.raced {
		c.raced = true
		return irodsclient_types.NewIRODSError(irodsclient_common.CATALOG_ALREADY_HAS_ITEM_BY_THAT_NAME)
	}
	c.made = append(c.made, path)
	return nil
}

func (c *collectionRaceStagingClient) InvalidateCacheForPath(path string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.invalidated = append(c.invalidated, path)
}

// Two syncs creating the same collection race: one of them is told it already
// exists. That is what it was asked for, and not a failure.
func TestMkdirThatLosesARaceForItsCollectionSucceeds(t *testing.T) {
	client := &collectionRaceStagingClient{}
	sf := newParallelSyncTestFS(t, client, 0)
	if err := sf.Mkdir("/zone/home/user/out"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	if err := sf.SyncAll(); err != nil {
		t.Fatalf("SyncAll = %v, want the existing collection accepted", err)
	}
	if len(client.invalidated) != 1 || client.invalidated[0] != "/zone/home/user/out" {
		t.Fatalf("invalidated %v, want the collection that raced", client.invalidated)
	}
	if len(client.made) != 1 {
		t.Fatalf("MakeDir succeeded %d times, want the retry once", len(client.made))
	}
}

// Without a connection limit a manager syncs one operation at a time, as it
// always did.
func TestStateManagerWithoutLimitSyncsOneAtATime(t *testing.T) {
	sm := NewStagingStateManager()
	var mu sync.Mutex
	running, peak := 0, 0
	sm.RegisterActionHandler(func(*StagingMetadata) error {
		mu.Lock()
		running++
		if running > peak {
			peak = running
		}
		mu.Unlock()
		time.Sleep(time.Millisecond)
		mu.Lock()
		running--
		mu.Unlock()
		return nil
	})
	for i := 0; i < 20; i++ {
		if err := sm.Create(fmt.Sprintf("/f-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := sm.SyncAll(); err != nil {
		t.Fatalf("SyncAll: %v", err)
	}
	if peak != 1 {
		t.Fatalf("%d operations ran at once, want 1", peak)
	}
}
