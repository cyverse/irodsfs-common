package stagingfs

import (
	"strings"
	"sync"
	"testing"

	"github.com/cockroachdb/errors"
	irodsclient_common "github.com/cyverse/go-irodsclient/irods/common"
	irodsclient_types "github.com/cyverse/go-irodsclient/irods/types"
)

// collectionMissingStagingClient is an iRODS where some collections do not
// exist. An upload into one fails the way go-irodsclient reports it.
type collectionMissingStagingClient struct {
	MockStagingClient
	mu          sync.Mutex
	missing     map[string]bool
	uploadErr   error
	mkdirErr    error
	uploaded    []string
	made        []string
	invalidated []string
}

func (c *collectionMissingStagingClient) UploadFileParallel(localPath string, irodsPath string, taskNum int, transferCallback irodsclient_common.TransferTrackerCallback) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.uploadErr != nil {
		return c.uploadErr
	}
	collectionPath := irodsPath[:strings.LastIndex(irodsPath, "/")]
	if c.missing[collectionPath] {
		// as go-irodsclient builds it when opening a data object
		missingErr := errors.Join(irodsclient_types.NewIRODSError(irodsclient_common.CAT_UNKNOWN_COLLECTION), irodsclient_types.NewFileNotFoundError(irodsPath))
		return errors.Wrapf(errors.Wrapf(missingErr, "failed to find the collection for path %q", irodsPath), "failed to open data object %q", irodsPath)
	}
	c.uploaded = append(c.uploaded, irodsPath)
	return nil
}

func (c *collectionMissingStagingClient) MakeDir(path string, recurse bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mkdirErr != nil {
		return c.mkdirErr
	}
	if !recurse {
		return errors.Newf("MakeDir(%q) without recurse cannot create missing parents", path)
	}
	c.made = append(c.made, path)
	for missing := range c.missing {
		if missing == path || strings.HasPrefix(path, missing+"/") {
			delete(c.missing, missing)
		}
	}
	return nil
}

func (c *collectionMissingStagingClient) InvalidateCacheForPath(path string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.invalidated = append(c.invalidated, path)
}

func newCollectionMissingTestFS(t *testing.T, client *collectionMissingStagingClient) *StagingFS {
	t.Helper()
	sf, err := NewStagingFS(&StagingFSConfig{LocalRootPath: t.TempDir(), Client: client})
	if err != nil {
		t.Fatalf("failed to create StagingFS: %v", err)
	}
	return sf
}

// An upload whose collection is gone from iRODS, with no MKDIR left to create
// it, used to fail on every retry and keep its session from ever being
// flushed. The collection is created, and the upload goes through.
func TestSyncAllCreatesMissingCollectionOfUpload(t *testing.T) {
	client := &collectionMissingStagingClient{missing: map[string]bool{
		"/zone/home/user/out":      true,
		"/zone/home/user/out/2024": true,
	}}
	sf := newCollectionMissingTestFS(t, client)

	const file = "/zone/home/user/out/2024/result.img"
	if err := sf.Create(file); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := sf.SyncAll(); err != nil {
		t.Fatalf("SyncAll = %v, want the collection created and the file uploaded", err)
	}

	if len(client.made) != 1 || client.made[0] != "/zone/home/user/out/2024" {
		t.Fatalf("created %v, want the collection of the file", client.made)
	}
	if len(client.invalidated) != 1 || client.invalidated[0] != "/zone/home/user/out/2024" {
		t.Fatalf("invalidated the cache of %v, want the collection of the file", client.invalidated)
	}
	if len(client.uploaded) != 1 || client.uploaded[0] != file {
		t.Fatalf("uploaded %v, want %q", client.uploaded, file)
	}
	if left := len(sf.sm.GetAll()); left != 0 {
		t.Fatalf("%d operations are left after SyncAll", left)
	}
}

// Any other failure of an upload is not a reason to create a collection.
func TestSyncAllDoesNotCreateCollectionForOtherUploadFailures(t *testing.T) {
	client := &collectionMissingStagingClient{
		uploadErr: irodsclient_types.NewIRODSError(irodsclient_common.CAT_NO_ACCESS_PERMISSION),
	}
	sf := newCollectionMissingTestFS(t, client)

	if err := sf.Create("/zone/home/user/denied.txt"); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := sf.SyncAll(); err == nil {
		t.Fatal("SyncAll succeeded, want the upload to fail")
	}
	if len(client.made) != 0 {
		t.Fatalf("created %v for an upload that failed for another reason", client.made)
	}
}

// When the collection cannot be created, the upload stays queued with its data
// and the error says both what failed and why the collection is missing.
func TestSyncAllKeepsUploadWhenMissingCollectionCannotBeCreated(t *testing.T) {
	client := &collectionMissingStagingClient{
		missing:  map[string]bool{"/zone/home/user/out": true},
		mkdirErr: irodsclient_types.NewIRODSError(irodsclient_common.CAT_NO_ACCESS_PERMISSION),
	}
	sf := newCollectionMissingTestFS(t, client)

	const file = "/zone/home/user/out/result.img"
	if err := sf.Create(file); err != nil {
		t.Fatalf("Create: %v", err)
	}
	err := sf.SyncAll()
	if err == nil {
		t.Fatal("SyncAll succeeded, want the upload to fail")
	}
	for _, expected := range []string{"CAT_UNKNOWN_COLLECTION", "failed to create the missing collection", "CAT_NO_ACCESS_PERMISSION"} {
		if !strings.Contains(err.Error(), expected) {
			t.Fatalf("SyncAll error %q does not contain %q", err.Error(), expected)
		}
	}
	if sf.sm.Get(file) == nil {
		t.Fatalf("the upload of %q was dropped", file)
	}
}
