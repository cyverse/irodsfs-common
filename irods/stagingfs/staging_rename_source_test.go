package stagingfs

import (
	"errors"
	"sync"
	"testing"

	irodsclient_common "github.com/cyverse/go-irodsclient/irods/common"
)

// dependsOn reports whether the operation queued for path waits on the
// operation queued for dependencyPath.
func dependsOn(t *testing.T, sm *StagingStateManager, path string, dependencyPath string) bool {
	t.Helper()
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	meta := sm.metadata[path]
	dependency := sm.metadata[dependencyPath]
	if meta == nil || dependency == nil {
		t.Fatalf("no operation is queued for %q or %q", path, dependencyPath)
	}
	for _, id := range sm.dag.get(meta.OperationID).Dependencies {
		if id == dependency.OperationID {
			return true
		}
	}
	return false
}

// A file renamed away and created again at its old path: the new file's upload
// must wait for the rename, or it would overwrite the file the rename is about
// to move.
func TestNewFileAtRenameSourceWaitsForRename(t *testing.T) {
	sm := NewStagingStateManager()
	if _, err := sm.Rename("/a", "/b"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := sm.Create("/a"); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !dependsOn(t, sm, "/a", "/b") {
		t.Fatal("the upload of the new /a does not wait for the rename of /a to /b")
	}
}

// The same for a directory renamed away and made again: everything queued
// below its old path waits for the rename.
func TestNewWorkBelowRenameDirSourceWaitsForRename(t *testing.T) {
	sm := NewStagingStateManager()
	if _, err := sm.RenameDir("/x", "/y"); err != nil {
		t.Fatalf("RenameDir: %v", err)
	}
	if err := sm.Mkdir("/x"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := sm.Create("/x/f"); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := sm.Create("/x2/f"); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if !dependsOn(t, sm, "/x", "/y") {
		t.Fatal("the MKDIR of the new /x does not wait for the rename of /x to /y")
	}
	if !dependsOn(t, sm, "/x/f", "/y") {
		t.Fatal("the upload of /x/f does not wait for the rename of /x to /y")
	}
	// a sibling whose name only starts with the same characters is not below /x
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	if deps := sm.dag.get(sm.metadata["/x2/f"].OperationID).Dependencies; len(deps) != 0 {
		t.Fatalf("the upload of /x2/f waits on %v, want nothing", deps)
	}
}

// renameFailingStagingClient fails the first rename and records the order in
// which the backend is changed.
type renameFailingStagingClient struct {
	MockStagingClient
	mu           sync.Mutex
	renameFailed bool
	calls        []string
}

func (c *renameFailingStagingClient) RenameFileToFile(srcPath string, destPath string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.renameFailed {
		c.renameFailed = true
		return errors.New("transient rename failure")
	}
	c.calls = append(c.calls, "RENAME "+srcPath+" "+destPath)
	return nil
}

func (c *renameFailingStagingClient) UploadFileParallel(localPath string, irodsPath string, taskNum int, transferCallback irodsclient_common.TransferTrackerCallback) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "UPLOAD "+irodsPath)
	return nil
}

// A sync goes on with the other operations when one fails. When the rename of
// /a failed, the upload of the new /a used to run anyway: it overwrote the
// original /a in iRODS, and the retried rename then moved the new data to /b,
// losing the original. The upload now waits until the rename has run.
func TestFailedRenameKeepsNewFileAtItsSourceQueued(t *testing.T) {
	client := &renameFailingStagingClient{}
	sf, err := NewStagingFS(&StagingFSConfig{LocalRootPath: t.TempDir(), Client: client})
	if err != nil {
		t.Fatalf("failed to create StagingFS: %v", err)
	}
	if err := sf.Rename("/a", "/b"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := sf.Create("/a"); err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := sf.SyncAll(); err == nil {
		t.Fatal("SyncAll succeeded, want the rename to fail")
	}
	if len(client.calls) != 0 {
		t.Fatalf("the backend was changed while the rename failed: %v", client.calls)
	}

	if err := sf.SyncAll(); err != nil {
		t.Fatalf("SyncAll after the failure: %v", err)
	}
	want := []string{"RENAME /a /b", "UPLOAD /a"}
	if len(client.calls) != len(want) || client.calls[0] != want[0] || client.calls[1] != want[1] {
		t.Fatalf("backend calls = %v, want %v", client.calls, want)
	}
}

// The dependency is persisted with the operation, so a restart keeps the order.
func TestRenameSourceDependencySurvivesRestore(t *testing.T) {
	dir := t.TempDir()
	db := openSmallTxnDB(t, dir)
	sm := NewStagingStateManagerWithPersistence(db)
	if _, err := sm.Rename("/a", "/b"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := sm.Create("/a"); err != nil {
		t.Fatalf("Create: %v", err)
	}

	restored, db := reopen(t, dir, db)
	defer db.Close()
	if !dependsOn(t, restored, "/a", "/b") {
		t.Fatal("the upload of the new /a no longer waits for the rename after a restore")
	}
}
