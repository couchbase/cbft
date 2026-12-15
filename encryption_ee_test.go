//  Copyright 2026-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

//go:build enterprise
// +build enterprise

package cbft

import (
	"math"
	"testing"
	"time"

	"github.com/blevesearch/bleve/v2"
	"github.com/blevesearch/bleve/v2/index/scorch"
	"github.com/couchbase/cbauth"
	"github.com/couchbase/cbgt"
)

// returns a BleveDest backed by a real bleve index. Batch workers are not
// started, so nothing else takes the dest's lock during the test.
func newKeysInUseTestDest(t *testing.T) (*BleveDest, bleve.Index) {
	t.Helper()

	bindex, err := bleve.New(t.TempDir()+"/idx", bleve.NewIndexMapping())
	if err != nil {
		t.Fatal(err)
	}
	if err = bindex.Index("doc1", map[string]string{"f": "hello"}); err != nil {
		t.Fatal(err)
	}

	bdest := &BleveDest{
		bindex:     bindex,
		partitions: make(map[string]*BleveDestPartition),
		stats:      cbgt.NewPIndexStoreStats(),
		copyStats:  &CopyPartitionStats{},
		stopCh:     make(chan struct{}),
		removeCh:   make(chan struct{}),
	}
	t.Cleanup(func() { _ = bdest.Close(false) })

	return bdest, bindex
}

// alias so the embedded field is not named Index, which would clash with the
// bleve.Index method of the same name
type wrappedBleveIndex = bleve.Index

// janitorAtReadIndex wraps a real bleve index. When asked for its file writer
// ids, it first plays the janitor and closes the dest, the same interleaving
// that crashed in MB-75560, but only if the dest's lock lets it. That keeps
// the test deterministic: either the lock is held for the read and the close
// cannot happen, or it is not and the close always happens.
type janitorAtReadIndex struct {
	wrappedBleveIndex
	bdest         *BleveDest
	closedMidRead bool
}

func (j *janitorAtReadIndex) FileWriterIDsInUse() (map[string]struct{}, error) {
	if j.bdest.m.TryLock() {
		// nothing stops BleveDest.Close from running right now
		j.closedMidRead = true
		_ = j.bdest.closeLOCKED(false)
		j.bdest.m.Unlock()
		return nil, nil
	}

	// with bleve v2.6.3 this panics if the index was just closed
	return j.wrappedBleveIndex.(bleve.IndexWithCallbacks).FileWriterIDsInUse()
}

func (j *janitorAtReadIndex) DropFileWriterIDs(ids map[string]struct{}) error {
	return j.wrappedBleveIndex.(bleve.IndexWithCallbacks).DropFileWriterIDs(ids)
}

// MB-75560: the keys in use refresh read the bleve index after the dest's
// lock was released, so the janitor could close the pindex mid-read (a
// rebalance moving it off the node) and the read panicked on the closed
// index. The dest must stay locked for the whole read.
func TestFileWriterIDsInUseBlocksConcurrentClose(t *testing.T) {
	bdest, bindex := newKeysInUseTestDest(t)

	racing := &janitorAtReadIndex{wrappedBleveIndex: bindex, bdest: bdest}
	bdest.m.Lock()
	bdest.bindex = racing
	bdest.m.Unlock()

	ids, err := bdest.fileWriterIDsInUse()

	if racing.closedMidRead {
		t.Fatal("dest was closed while its bleve index was being read; " +
			"the dest lock must be held for the whole read")
	}
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if len(ids) == 0 {
		t.Fatal("expected file writer ids from the open index")
	}
}

// A dest the janitor has already closed must be skipped without touching the
// closed bleve index.
func TestFileWriterIDsInUseClosedDest(t *testing.T) {
	bdest, _ := newKeysInUseTestDest(t)

	if err := bdest.Close(false); err != nil {
		t.Fatal(err)
	}

	ids, err := bdest.fileWriterIDsInUse()
	if err != nil || len(ids) != 0 {
		t.Fatalf("expected no ids and no error for a closed dest, "+
			"got ids: %v, err: %v", ids, err)
	}
}

// returns a key store over a manager whose (empty) data dir has been loaded,
// without the background monitor, so refreshes run only when the test asks
func newImportedKeysTestKeyStore(t *testing.T) *keyStore {
	t.Helper()

	mgr := cbgt.NewManager(cbgt.VERSION, cbgt.NewCfgMem(), cbgt.NewUUID(),
		nil, "", 1, "", ":1000", t.TempDir(), "some-datasource", nil)
	if err := mgr.LoadDataDir(); err != nil {
		t.Fatal(err)
	}
	for i := 0; !mgr.BootingDone(); i++ {
		if i == 500 {
			t.Fatal("manager did not finish loading its data dir")
		}
		time.Sleep(10 * time.Millisecond)
	}

	ks := &keyStore{
		mgr:          mgr,
		keys:         make(map[string]*cbauth.EncrKeysInfo),
		newKeys:      make(map[string]map[string]struct{}),
		refreshCh:    make(chan struct{}, 1),
		importedKeys: make(map[string]map[string]map[string]uint64),
	}
	ks.keysInUseCache.Store(&map[string]map[string]struct{}{})
	return ks
}

func requireKeyInUse(t *testing.T, ks *keyStore, bucketUUID, keyId string,
	want bool) {
	t.Helper()

	keys, err := ks.getKeysInUse(bucketKeyType, bucketUUID)
	if err != nil {
		t.Fatal(err)
	}
	if _, got := keys[keyId]; got != want {
		t.Fatalf("key %s in use: got %v, want %v (keys in use: %v)",
			keyId, got, want, keys)
	}
}

func TestKeyIdFromKeyFileName(t *testing.T) {
	for name, want := range map[string]string{
		"80b0661a-9aca-4b65-b71f-abb28b690f76.key.1":     "80b0661a-9aca-4b65-b71f-abb28b690f76",
		"80b0661a-9aca-4b65-b71f-abb28b690f76.key.1_KEY": "80b0661a-9aca-4b65-b71f-abb28b690f76",
		"80b0661a-9aca-4b65-b71f-abb28b690f76":           "80b0661a-9aca-4b65-b71f-abb28b690f76",
		"":                                               "",
	} {
		if got := keyIdFromKeyFileName(name); got != want {
			t.Errorf("keyIdFromKeyFileName(%q) = %q, want %q", name, got, want)
		}
	}
}

// MB-76253: ns_server garbage collects keys during the import of a file-copied
// pindex's keys, and the pindex can only be scanned for keys in use once it is
// opened, after the import. The imported key must be reported in use from
// before the import, including across refreshes that cannot read the pindex
// yet (which also reset the newKeys cache), until a refresh has read it.
func TestImportedKeysReportedUntilPIndexRead(t *testing.T) {
	ks := newImportedKeysTestKeyStore(t)
	const pindex, bucketUUID, key = "pindex_a", "bucket5uuid", "80b0661a"

	ks.addImportedKeys(pindex, bucketKeyType, bucketUUID, []string{key})
	requireKeyInUse(t, ks, bucketUUID, key, true)

	// keys of other buckets are not affected
	requireKeyInUse(t, ks, "otheruuid", key, false)

	// a refresh that does not read the pindex keeps reporting its keys
	ks.refreshKeysInUseCache()
	requireKeyInUse(t, ks, bucketUUID, key, true)

	// a refresh, started after the import, that read the pindex's opened index
	// releases them
	refreshGen := ks.importedKeysGeneration()
	ks.releaseImportedKeys(map[string]struct{}{pindex: {}}, 0, refreshGen)
	requireKeyInUse(t, ks, bucketUUID, key, false)
}

// removing a pindex releases its imported keys, and only its own; a bucket left
// without imported keys is dropped from the store
func TestImportedKeysReleasedPerPIndex(t *testing.T) {
	ks := newImportedKeysTestKeyStore(t)
	const bucketUUID = "bucket5uuid"

	ks.addImportedKeys("pindex_a", bucketKeyType, bucketUUID, []string{"80b0661a"})
	ks.addImportedKeys("pindex_b", bucketKeyType, bucketUUID, []string{"63d40a2b"})

	ks.releaseImportedKeys(map[string]struct{}{"pindex_a": {}}, 0, math.MaxUint64)
	requireKeyInUse(t, ks, bucketUUID, "80b0661a", false)
	requireKeyInUse(t, ks, bucketUUID, "63d40a2b", true)

	ks.releaseImportedKeys(map[string]struct{}{"pindex_b": {}}, 0, math.MaxUint64)
	requireKeyInUse(t, ks, bucketUUID, "63d40a2b", false)
	if len(ks.importedKeys) != 0 {
		t.Fatalf("expected no imported keys left, got %v", ks.importedKeys)
	}
}

// A pindex that moves off the node and back by file copy keeps its name. A
// keys in use refresh that read the old instance's opened index, and only
// finishes after the new instance imported its keys, must not release the new
// instance's keys, including a key with the same id as one of the old ones.
func TestImportedKeysRefreshDoesNotReleaseLaterImport(t *testing.T) {
	ks := newImportedKeysTestKeyStore(t)
	const pindex, bucketUUID = "pindex_a", "bucket5uuid"
	pindexes := map[string]struct{}{pindex: {}}

	// the old instance imported its keys
	ks.addImportedKeys(pindex, bucketKeyType, bucketUUID,
		[]string{"80b0661a", "shared"})

	// a refresh starts, and reads the old instance's opened index
	refreshGen := ks.importedKeysGeneration()

	// the pindex is removed, then comes back under the same name, and the new
	// instance imports its keys while its index is not open yet
	ks.releaseImportedKeys(pindexes, 0, math.MaxUint64)
	ks.addImportedKeys(pindex, bucketKeyType, bucketUUID,
		[]string{"63d40a2b", "shared"})

	// the refresh finishes and releases what it read
	ks.releaseImportedKeys(pindexes, 0, refreshGen)
	requireKeyInUse(t, ks, bucketUUID, "63d40a2b", true)
	requireKeyInUse(t, ks, bucketUUID, "shared", true)

	// the same, without the old keys being released by the removal first
	ks.addImportedKeys(pindex, bucketKeyType, bucketUUID, []string{"olderkey"})
	refreshGen = ks.importedKeysGeneration()
	ks.addImportedKeys(pindex, bucketKeyType, bucketUUID, []string{"newerkey"})
	ks.releaseImportedKeys(pindexes, 0, refreshGen)
	requireKeyInUse(t, ks, bucketUUID, "olderkey", false)
	requireKeyInUse(t, ks, bucketUUID, "newerkey", true)
}

// A failed import stops reporting the keys it added, but not keys a newer
// instance of the same pindex imported meanwhile, even with the same id.
func TestImportedKeysFailedImportReleasesOnlyItsOwn(t *testing.T) {
	ks := newImportedKeysTestKeyStore(t)
	const pindex, bucketUUID = "pindex_a", "bucket5uuid"
	pindexes := map[string]struct{}{pindex: {}}

	failedGen := ks.addImportedKeys(pindex, bucketKeyType, bucketUUID,
		[]string{"80b0661a", "shared"})
	ks.addImportedKeys(pindex, bucketKeyType, bucketUUID,
		[]string{"63d40a2b", "shared"})

	ks.releaseImportedKeys(pindexes, failedGen, failedGen)
	requireKeyInUse(t, ks, bucketUUID, "80b0661a", false)
	requireKeyInUse(t, ks, bucketUUID, "63d40a2b", true)
	requireKeyInUse(t, ks, bucketUUID, "shared", true)
}

// the keys in use refresh releases a pindex's imported keys only when it got
// non-nil ids from the pindex's dest. That holds only for an opened index: a
// file copy in progress (no-op index) and a closed dest give nil ids.
func TestFileWriterIDsInUseNilUnlessOpened(t *testing.T) {
	noop := &BleveDest{bindex: &noopBleveIndex{name: "pindex_a"}}
	if ids, err := noop.fileWriterIDsInUse(); ids != nil || err != nil {
		t.Fatalf("no-op index: expected nil ids and no error, got %v, %v",
			ids, err)
	}

	closed := &BleveDest{}
	if ids, err := closed.fileWriterIDsInUse(); ids != nil || err != nil {
		t.Fatalf("closed dest: expected nil ids and no error, got %v, %v",
			ids, err)
	}

	// an empty opened index, with nothing written by a key yet
	bindex, err := bleve.NewUsing(t.TempDir()+"/idx", bleve.NewIndexMapping(),
		scorch.Name, scorch.Name, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer bindex.Close()

	opened := &BleveDest{bindex: bindex}
	ids, err := opened.fileWriterIDsInUse()
	if err != nil || ids == nil {
		t.Fatalf("opened index: expected non-nil ids and no error, got %v, %v",
			ids, err)
	}
}
