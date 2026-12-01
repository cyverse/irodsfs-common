package stagingfs

import (
	"errors"
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v3"
)

// largeBacklogSize is how many pending operations the tests stage. With the
// small memtable of openSmallTxnDB, writing all of them in one transaction is
// more than a transaction holds, as it is for a real backlog of thousands of
// operations with the default options.
const largeBacklogSize = 1000

// openSmallTxnDB opens a Badger database whose transactions hold about 150KB,
// so that a backlog of a thousand operations overflows one.
func openSmallTxnDB(t *testing.T, dir string) *badger.DB {
	t.Helper()
	options := badger.DefaultOptions(dir).
		WithLogger(nil).
		WithMemTableSize(1 << 20).
		WithValueThreshold(1 << 10)
	db, err := badger.Open(options)
	if err != nil {
		t.Fatalf("failed to open Badger: %v", err)
	}
	return db
}

// stageLargeBacklog stages largeBacklogSize new files and checks that writing
// all their operations in one transaction fails, so that every test built on
// it exercises a backlog larger than a transaction.
func stageLargeBacklog(t *testing.T, sm *StagingStateManager) {
	t.Helper()
	for i := 0; i < largeBacklogSize; i++ {
		if err := sm.Create(fmt.Sprintf("/backlog/directory-with-a-long-name/file-%05d.dat", i)); err != nil {
			t.Fatalf("failed to stage file %d: %v", i, err)
		}
	}

	sm.mu.RLock()
	defer sm.mu.RUnlock()
	err := sm.db.Update(func(txn *badger.Txn) error {
		for id := range sm.dag.nodes {
			if err := sm.persistOperationTxn(txn, id); err != nil {
				return err
			}
		}
		return nil
	})
	if !errors.Is(err, badger.ErrTxnTooBig) {
		t.Fatalf("writing the whole backlog in one transaction returned %v, want ErrTxnTooBig", err)
	}
}

// reopen closes db and restores its staging state from a new handle, which
// also validates that the persisted DAG has no dangling dependency.
func reopen(t *testing.T, dir string, db *badger.DB) (*StagingStateManager, *badger.DB) {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatalf("failed to close Badger: %v", err)
	}
	db = openSmallTxnDB(t, dir)
	restored := NewStagingStateManagerWithPersistence(db)
	if err := restored.Restore(); err != nil {
		t.Fatalf("failed to restore: %v", err)
	}
	return restored, db
}

// Removing a never-uploaded file used to write the whole backlog in one
// transaction and fail with ErrTxnTooBig, leaving memory and disk apart.
func TestDeleteNewFileWithLargeBacklog(t *testing.T) {
	dir := t.TempDir()
	db := openSmallTxnDB(t, dir)
	sm := NewStagingStateManagerWithPersistence(db)
	stageLargeBacklog(t, sm)

	const victim = "/victim.txt"
	if err := sm.Create(victim); err != nil {
		t.Fatalf("failed to stage %q: %v", victim, err)
	}
	if err := sm.Delete(victim); err != nil {
		t.Fatalf("Delete(%q) = %v", victim, err)
	}

	restored, db := reopen(t, dir, db)
	defer db.Close()
	if restored.Get(victim) != nil {
		t.Fatalf("%q came back after a restore", victim)
	}
	if len(restored.dag.nodes) != largeBacklogSize {
		t.Fatalf("restored %d operations, want %d", len(restored.dag.nodes), largeBacklogSize)
	}
}

// Completing an operation used to write the whole backlog in one transaction,
// so no completion could be recorded and the same upload ran over and over.
// The operation that depended on it must be persisted without the edge.
func TestCompleteOperationWithLargeBacklog(t *testing.T) {
	dir := t.TempDir()
	db := openSmallTxnDB(t, dir)
	sm := NewStagingStateManagerWithPersistence(db)
	stageLargeBacklog(t, sm)

	// an upload followed by a rename of it: one waits on the other
	if err := sm.Modify("/old.txt"); err != nil {
		t.Fatalf("failed to queue upload: %v", err)
	}
	if _, err := sm.Rename("/old.txt", "/new.txt"); err != nil {
		t.Fatalf("failed to queue rename: %v", err)
	}

	var first *StagingMetadata
	sm.mu.RLock()
	for _, op := range sm.dag.nodes {
		if (op.Metadata.Path == "/old.txt" || op.Metadata.Path == "/new.txt") && len(op.Dependencies) == 0 {
			copyMeta := *op.Metadata
			first = &copyMeta
		}
	}
	sm.mu.RUnlock()
	if first == nil {
		t.Fatal("found no runnable operation of the upload and rename pair")
	}

	sm.RegisterActionHandler(func(*StagingMetadata) error { return nil })
	if err := sm.syncOne(first); err != nil {
		t.Fatalf("syncOne(%s %q) = %v", first.Action, first.Path, err)
	}

	restored, db := reopen(t, dir, db)
	defer db.Close()
	if restored.dag.get(first.OperationID) != nil {
		t.Fatalf("completed operation %s came back after a restore", first.OperationID)
	}
	if len(restored.dag.nodes) != largeBacklogSize+1 {
		t.Fatalf("restored %d operations, want %d", len(restored.dag.nodes), largeBacklogSize+1)
	}
}

// Cancelling or moving a small subtree touches only that subtree, however
// large the rest of the backlog is.
func TestSubtreeChangesWithLargeBacklog(t *testing.T) {
	dir := t.TempDir()
	db := openSmallTxnDB(t, dir)
	sm := NewStagingStateManagerWithPersistence(db)
	stageLargeBacklog(t, sm)

	for _, path := range []string{"/gone/a.txt", "/gone/b.txt", "/moving/a.txt", "/moving/b.txt"} {
		if err := sm.Create(path); err != nil {
			t.Fatalf("failed to stage %q: %v", path, err)
		}
	}
	if _, err := sm.Rmdir("/gone", true, true); err != nil {
		t.Fatalf("Rmdir(/gone) = %v", err)
	}
	if _, err := sm.RenameDir("/moving", "/moved"); err != nil {
		t.Fatalf("RenameDir(/moving, /moved) = %v", err)
	}

	restored, db := reopen(t, dir, db)
	defer db.Close()
	for _, path := range []string{"/gone/a.txt", "/gone/b.txt", "/moving/a.txt", "/moving/b.txt"} {
		if restored.Get(path) != nil {
			t.Fatalf("%q is still staged after a restore", path)
		}
	}
	for _, path := range []string{"/moved/a.txt", "/moved/b.txt"} {
		if restored.Get(path) == nil {
			t.Fatalf("%q is not staged after a restore", path)
		}
	}
}

// Repairing a large backlog rewrites every operation, more than a transaction
// holds.
func TestRestoreWithRepairWithLargeBacklog(t *testing.T) {
	dir := t.TempDir()
	db := openSmallTxnDB(t, dir)
	sm := NewStagingStateManagerWithPersistence(db)
	stageLargeBacklog(t, sm)

	sm.mu.RLock()
	ids := make([]string, 0, len(sm.dag.nodes))
	for id := range sm.dag.nodes {
		ids = append(ids, id)
	}
	sm.mu.RUnlock()
	for _, id := range ids {
		sm.markOperationBlockedPublic(id)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("failed to close Badger: %v", err)
	}

	db = openSmallTxnDB(t, dir)
	repairing := NewStagingStateManagerWithPersistence(db)
	repaired, err := repairing.RestoreWithRepair()
	if err != nil {
		t.Fatalf("RestoreWithRepair() = %v", err)
	}
	if repaired != largeBacklogSize {
		t.Fatalf("RestoreWithRepair repaired %d, want %d", repaired, largeBacklogSize)
	}

	restored, db := reopen(t, dir, db)
	defer db.Close()
	for id, op := range restored.dag.nodes {
		if op.State == OperationBlocked {
			t.Fatalf("operation %s is still blocked after the repair was persisted", id)
		}
	}
}

func TestClearWithLargeBacklog(t *testing.T) {
	dir := t.TempDir()
	db := openSmallTxnDB(t, dir)
	sm := NewStagingStateManagerWithPersistence(db)
	stageLargeBacklog(t, sm)

	if err := sm.Clear(); err != nil {
		t.Fatalf("Clear() = %v", err)
	}

	restored, db := reopen(t, dir, db)
	defer db.Close()
	if len(restored.dag.nodes) != 0 || len(restored.GetAll()) != 0 {
		t.Fatalf("restored %d operations and %d paths after Clear, want none", len(restored.dag.nodes), len(restored.GetAll()))
	}
}
