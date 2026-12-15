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
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blevesearch/bleve/v2"
	index "github.com/blevesearch/bleve_index_api"
	"github.com/couchbase/cbauth"
	"github.com/couchbase/cbauth/cbauthimpl"
	"github.com/couchbase/cbft/search_history"
	"github.com/couchbase/cbgt"
	log "github.com/couchbase/clog"
	gocbcrypto "github.com/couchbase/gocbcrypto"
)

// ------------------------- encryption manager implementation -----------------------

var encryptionManagerInstance *encryptionManager
var encryptionManagerOnce sync.Once
var pindexCallbacksOnce sync.Once

// This is responsible for all encryption related operations.
// Managing encryption, decryption, key management,
// bleve callbacks, cbauth callbacks and bucket updates related to encryption.
type encryptionManager struct {
	mgr *cbgt.Manager

	// key store is responsible for managing encryption keys
	// and caching keys in use for different buckets and key types
	keyStore *keyStore

	// bucket store is responsible for managing bucket name to UUID mappings
	// and caching the mappings for quick retrieval
	bucketStore *bucketStore

	// pindex source store caches pindex name to source (bucket) name
	// mappings for non-scoped indexes, so the bleve writer hook does
	// not have to consult the cfg on every file creation
	pindexSourceStore *pindexSourceStore
}

// unique context used for deriving encryption keys for search service
var searchEncryptionContext = []byte("search")

const (
	// key types tracked by search's encryption manager
	bucketKeyType = "service_bucket"
	otherKeyType  = "other"
	// cipher key string
	aes256gcmCipher = "AES-256-GCM"
	// nonce length for AES-256-GCM encryption
	noncelength = 12
	// timeout for getting encryption keys from cbauth
	getKeyTimeout = 2 * time.Minute
	// timeout for key import by cbauth during rebalance
	importKeyTimeout = 2 * 60 * 1000 // 2 minutes in milliseconds
	// number of parallel workers for drop keys operation
	numParallelDrops = 4
)

// NewEncryptionManager creates a new instance of encryption manager and registers
// the necessary callbacks with cbauth and cbgt manager. It returns an error if
// there is an issue with registering the callbacks or creating the manager.
func NewEncryptionManager(mgr *cbgt.Manager) (*encryptionManager, error) {
	if mgr == nil {
		return nil, fmt.Errorf("encryptionManager: manager cannot be nil")
	}

	encryptionManagerOnce.Do(func() {
		encryptionManagerInstance = &encryptionManager{
			keyStore:          newKeyStore(mgr),
			bucketStore:       newBucketStore(mgr),
			pindexSourceStore: newPIndexSourceStore(mgr),
			mgr:               mgr,
		}
	})

	// register callbacks with cbauths for key functionality
	err := cbauth.RegisterEncryptionKeysCallbacks(
		encryptionManagerInstance.refreshKeys,
		encryptionManagerInstance.getInUseKeys,
		encryptionManagerInstance.dropKeys,
		encryptionManagerInstance.synchroniseKeys,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to register encryption keys callbacks: %w",
			err)
	}

	// register callbacks with bleve for readers and writers
	index.WriterHook = encryptionManagerInstance.bleveWriterHook
	index.ReaderHook = encryptionManagerInstance.bleveReaderHook

	// search_history derives keys from the same path-shaped context as bleve;
	// reuse the bleve hooks directly. Per-record callback caching lives inside
	// search_history's logWriter so the hook itself stays stateless.
	search_history.WriterHook = encryptionManagerInstance.bleveWriterHook
	search_history.ReaderHook = encryptionManagerInstance.bleveReaderHook

	// register callbacks with cbgt manager for bucket updates and file encryption/decryption
	mgr.SetBucketUpdateCallback(
		encryptionManagerInstance.bucketUpdateCallback)
	mgr.SetEncryptAndWriteFileCallback(
		encryptionManagerInstance.encryptAndWriteFile)
	mgr.SetDecryptAndReadFileCallback(
		encryptionManagerInstance.decryptAndReadFile)

	// a pindex added to or removed from this node, such as one moved by a
	// rebalance, changes the keys in use. Wrap the existing callback to refresh
	// the keys in use.
	pindexCallbacksOnce.Do(func() {
		prevOnCreate := cbgt.RegisteredPIndexCallbacks.OnCreate
		cbgt.RegisteredPIndexCallbacks.OnCreate = func(pindexName string) {
			if prevOnCreate != nil {
				prevOnCreate(pindexName)
			}
			encryptionManagerInstance.pindexChanged(pindexName)
		}

		prevOnDelete := cbgt.RegisteredPIndexCallbacks.OnDelete
		cbgt.RegisteredPIndexCallbacks.OnDelete = func(pindexName string) {
			if prevOnDelete != nil {
				prevOnDelete(pindexName)
			}
			// a removed pindex no longer needs the keys imported with it
			encryptionManagerInstance.keyStore.releaseImportedKeys(
				map[string]struct{}{pindexName: {}}, 0, math.MaxUint64)
			encryptionManagerInstance.pindexChanged(pindexName)
		}
	})

	log.Print("encryptionManager: encryption manager created and callbacks " +
		"registered successfully")

	return encryptionManagerInstance, nil
}

// ---------------------------- callbacks implementation --------------------------

// requests a keys in use cache refresh when a pindex is registered on or
// unregistered from this node
func (em *encryptionManager) pindexChanged(pindexName string) {
	em.keyStore.requestRefresh()
}

// updates bucket cache when there is an index introduction/deletion,
// which is the only time we need to check bucket UUID changes.
// The pindex source cache is also cleared here - index create/update/
// delete mints new pindex names
func (em *encryptionManager) bucketUpdateCallback() {
	em.bucketStore.refreshBucketUUIDMap()
	em.pindexSourceStore.reset()
}

// The callback is called in a separate go-routine (not protected by mutex)
// when there is a change in encryption keys. Returns nil if keys are ok, or
// "error" if any of the mandatory keys is missing and the service can't
// continue working. The callback must not take longer than a few seconds.
func (em *encryptionManager) refreshKeys(keyData cbauth.KeyDataType) error {
	log.Printf("encryptionManager: refreshKeys callback called for key data %v",
		keyData)

	keysInUse, err := em.keyStore.getKeysInUse(keyData.TypeName, keyData.BucketUUID)
	if err != nil {
		// log and continue operation when keys in use fails
		// failure is likely due to booting up
		log.Printf("encryptionManager: failed to get keys in use for key data "+
			"%v: %v", keyData, err)
	}

	newKeyInfo, err := em.getEncryptionKeys(keyData)
	if err != nil {
		return err
	}

	newKeysMap := make(map[string]struct{})
	for _, key := range newKeyInfo.Keys {
		newKeysMap[key.Id] = struct{}{}
	}

	// compare all of the keys in use with the new keys. If any of the keys in use is not
	// present in the new keys, return an error as we cannot guarantee continued
	// operation without the key. The empty key ID signals unencrypted data and
	// is not present in cbauth's key registry, so exclude it from validation.
	delete(keysInUse, "")
	for keyId := range keysInUse {
		if _, exists := newKeysMap[keyId]; !exists {
			return fmt.Errorf("encryptionManager: key with ID %s is still in "+
				"use but not present in new keys for key data %v", keyId, keyData)
		}
	}

	// update the key store with the new keys
	em.keyStore.updateMasterKey(keyData.BucketUUID, keyData.TypeName, newKeyInfo)

	log.Printf("encryptionManager: refreshKeys completed successfully for key data %v, "+
		"new active key ID: %s", keyData, newKeyInfo.ActiveKeyId)
	return nil
}

// The callback is called in a separate go-routine (not protected by mutex) when
// Cluster Manager performs garbage collection for unused keys. The goal is to
// determine which keys are actually used by the service. Returns list of key
// ids that are being used. The callback must return quickly. The service
// should cache the list of keys in use if its calculation requires significant
// time.
// The service must include the empty key (empty key id) in the returned list if
// and only if there is unencrypted data on disk.
func (em *encryptionManager) getInUseKeys(keyData cbauth.KeyDataType) (
	[]string, error) {
	// get all of the keys in use from the cache
	keysInUse, err := em.keyStore.getKeysInUse(keyData.TypeName, keyData.BucketUUID)
	if err != nil {
		return nil, fmt.Errorf("encryptionManager: failed to get keys in "+
			"use for key data %v: %w", keyData, err)
	}

	// append the active key for the bucket if it's not already present in the
	// keys obtained
	keyInfo, err := em.keyStore.getKeyInfo(keyData.TypeName, keyData.BucketUUID)
	if err != nil {
		return nil, fmt.Errorf("encryptionManager: failed to get active key for "+
			"key data %v: %w", keyData, err)
	}

	if _, ok := keysInUse[keyInfo.ActiveKeyId]; !ok {
		keysInUse[keyInfo.ActiveKeyId] = struct{}{}
	}

	keys := make([]string, 0, len(keysInUse))
	for keyId := range keysInUse {
		keys = append(keys, keyId)
	}

	return keys, nil
}

// The callback is called in a separate go-routine (not protected by mutex) when
// Cluster Manager needs to get rid of one or more encryption keys. This means
// that the service should find the data that is encrypted by the specified keys,
// and re-encrypt that data with the current active key. The callback must not
// block. The service should initiate the process of re-encryption and return
// immediately. When re-encryption is finished, the service should call
// KeysDropComplete(DataType, Res).
// KeyIdsToDrop may include the empty key (empty key id), which should be treated
// as an ask to encrypt the data on disk that is not encrypted yet.
func (em *encryptionManager) dropKeys(keyData cbauth.KeyDataType,
	KeyIdsToDrop []string) {
	log.Printf("encryptionManager: dropKeys callback called for key data %v "+
		"and keys to drop %v", keyData, KeyIdsToDrop)

	if em.mgr != nil && em.mgr.BootingDone() {
		go em.dropKeysAsync(keyData, KeyIdsToDrop)
	} else {
		// should not be hit considering that encryption keys should be loaded
		// before cbauth issues a drop keys callback, but adding a safeguard
		// just in case to avoid potential issues.
		go func() {
			log.Printf("encryptionManager: manager is not ready for drop keys request, "+
				"waiting for boot to complete. Key data: %v, keys to drop: %v",
				keyData, KeyIdsToDrop)
			em.keyStore.waitPreLoad()
			log.Printf("encryptionManager: boot completed, proceeding with drop"+
				" keys for key data %v and keys to drop %v", keyData, KeyIdsToDrop)
			em.dropKeysAsync(keyData, KeyIdsToDrop)
		}()
	}
}

func (em *encryptionManager) dropKeysAsync(keyData cbauth.KeyDataType,
	KeyIdsToDrop []string) {
	_, pIndexes := em.mgr.CurrentMaps()
	keysToDropMap := make(map[string]struct{})
	for _, keyId := range KeyIdsToDrop {
		keysToDropMap[keyId] = struct{}{}
	}
	// initialize channels for jobs and errors. The error buffer also covers
	// the otherKeyType branch (planPIndexes + search history goroutines).
	jobs := make(chan *cbgt.PIndex, len(pIndexes))
	errs := make(chan error, len(pIndexes)+2)
	wg := sync.WaitGroup{}

	// traverse through all planPIndexes and re-encrypt the ones encrypted with the keys to drop
	if keyData.TypeName == otherKeyType {
		wg.Add(2)
		go em.dropPlanPIndexes(keysToDropMap, &wg, errs)
		go em.dropSearchHistory(keysToDropMap, &wg, errs)
	} else {
		for _ = range numParallelDrops {
			go em.dropWorker(jobs, keyData, keysToDropMap, &wg, errs)
		}

		// traverse through all pindexes and re-encrypt the ones
		// encrypted with the keys to drop.
		for _, pIndex := range pIndexes {
			wg.Add(1)
			jobs <- pIndex
		}
	}

	// blockingly wait for all re-encryption go-routines to finish and
	// aggregate errors if any before calling KeysDropComplete
	go func() {
		wg.Wait()
		// close channels so workers can exit
		close(jobs)
		close(errs)
		errMsg := ""
		for err := range errs {
			if err != nil {
				errMsg += err.Error() + "; "
			}
		}
		if errMsg != "" {
			log.Printf("encryptionManager: errors occurred during key drop: %s",
				errMsg)
			cbauth.KeysDropComplete(keyData,
				fmt.Errorf("encryptionManager: errors occurred during "+
					"key drop: %s", errMsg))
		} else {
			log.Printf("encryptionManager: keys drop completed successfully "+
				"for key data - %+v and key IDs to drop - %v",
				keyData, KeyIdsToDrop)
			cbauth.KeysDropComplete(keyData, nil)
		}
		em.bucketStore.refreshBucketUUIDMap()
		em.keyStore.refreshKeysInUseCache()
	}()

	return
}

// re-encrypts records in the search history log whose key id is in the
// keysToDropMap. Runs in its own goroutine under the same WaitGroup as
// dropPlanPIndexes so the drop-keys API stays unblocked but the final
// KeysDropComplete only fires after both finish.
func (em *encryptionManager) dropSearchHistory(keysToDropMap map[string]struct{},
	wg *sync.WaitGroup, errs chan error) {
	defer wg.Done()
	if search_history.Service == nil {
		return
	}
	if err := search_history.Service.Reencrypt(keysToDropMap); err != nil {
		log.Printf("encryptionManager: failed to re-encrypt search history: %v",
			err)
		errs <- err
	}
}

func (em *encryptionManager) dropPlanPIndexes(keysToDropMap map[string]struct{}, wg *sync.WaitGroup, errs chan error) {
	defer wg.Done()
	planPIndexesPath := filepath.Join(em.mgr.DataDir(), "planPIndexes")
	files, err := os.ReadDir(planPIndexesPath)
	if err != nil {
		log.Printf("encryptionManager: failed to read planPIndexes directory at "+
			"path %s: %v", planPIndexesPath, err)
		errs <- err
		return
	}

	for _, file := range files {
		if file.IsDir() {
			continue
		}
		path := filepath.Join(planPIndexesPath, file.Name())
		err = em.reencryptFile(path, keysToDropMap)
		if err != nil {
			log.Printf("encryptionManager: failed to re-encrypt planPIndexes "+
				"file at path %s: %v", path, err)
			errs <- err
			return
		}
	}
}

func (em *encryptionManager) dropPIndex(pIndex *cbgt.PIndex, keysToDropMap map[string]struct{}) error {
	info, err := em.pindexSourceStore.getPIndexInfo(pIndex.Name)
	if err != nil {
		log.Printf("encryptionManager: failed to get pindex info for "+
			"pindex %s: %v", pIndex.Name, err)
		return err
	}

	// a pindex that cannot be encrypted only ever holds the empty key, so
	// nothing is dropped and only a request to drop the empty key is
	// reported as failed
	if !info.encryptable() {
		if _, ok := keysToDropMap[""]; !ok {
			return nil
		}
		err = fmt.Errorf("index %s (pindex %s) uses zap segment version %d, "+
			"which does not support encryption. Recreate the index with "+
			"segmentVersion %d or higher to encrypt it", pIndex.IndexName,
			pIndex.Name, info.segmentVersion,
			bleveHierarchicalNestedBinaryVectorGeoV2ZapVersion)
		log.Warnf("encryptionManager: %v", err)
		return err
	}

	// obtain the bleve index for the pindex
	bIndex, _, _, err := bleveIndex(pIndex)
	if err != nil {
		log.Printf("encryptionManager: failed to get bleve index for "+
			"pindex %s: %v", pIndex.Name, err)
		return err
	}

	// drop the file writer ids used by the index
	if cIndex, ok := bIndex.(bleve.IndexWithCallbacks); ok {
		err := cIndex.DropFileWriterIDs(keysToDropMap)
		if err != nil {
			log.Printf("encryptionManager:failed to re-encrypt index for "+
				"pindex %s: %v", pIndex.Name, err)
			return err
		}
	}

	path := pIndex.Path
	if path == "" {
		log.Printf("encryptionManager: empty path for pindex %s, skipping "+
			"re-encryption", pIndex.Name)
		return fmt.Errorf("empty path for pindex %s", pIndex.Name)
	}

	// re-encrypt meta files associated with the pindex as well
	for _, metaFile := range []string{"PINDEX_BLEVE_META", "PINDEX_META"} {
		metaFilePath := filepath.Join(path, metaFile)
		err = em.reencryptFile(metaFilePath, keysToDropMap)
		if err != nil {
			log.Printf("encryptionManager: failed to re-encrypt "+
				"meta file %s for pindex %s: %v",
				metaFile, pIndex.Name, err)
			return err
		}
	}

	return nil
}

func (em *encryptionManager) dropWorker(jobs <-chan *cbgt.PIndex, keyData cbauth.KeyDataType, keysToDropMap map[string]struct{},
	wg *sync.WaitGroup, errs chan error) {
	for pIndex := range jobs {
		if pIndex.SourceUUID == keyData.BucketUUID {
			err := em.dropPIndex(pIndex, keysToDropMap)
			if err != nil {
				errs <- err
			}
		}
		wg.Done()
	}
}

// Not applicable to search service as we do not store keys outside rebalances
func (em *encryptionManager) synchroniseKeys(keyData cbauth.KeyDataType) error {
	return nil
}

// -------------------------- cbauth connectors for keys -----------------------

// obtain encryption keys from cbauth for the given key data
func (em *encryptionManager) getEncryptionKeys(keyData cbauth.KeyDataType) (
	*cbauth.EncrKeysInfo, error) {
	// try to get keys non blockingly if possible
	newKeyInfo, err := cbauth.GetEncryptionKeys(keyData)
	if err == cbauth.ErrKeysNotAvailable {
		// attempt to get keys blockingly with a timeout.
		ctx, cancel := context.WithTimeout(context.Background(), getKeyTimeout)
		defer cancel()
		newKeyInfo, err = cbauth.GetEncryptionKeysBlocking(ctx, keyData)
	}
	if err != nil {
		return nil, fmt.Errorf("encryptionManager: failed to get encryption keys "+
			"for key data %v: %w", keyData, err)
	}

	return newKeyInfo, nil
}

// ---------------------------- utility functions ----------------------------
func (em *encryptionManager) getAllKeysInUse() (map[string][]string, error) {
	return em.keyStore.getAllKeysInUse()
}

// obtain the active key for the given bucket and key type
func (em *encryptionManager) getKey(keyType, bucketUUID string) (*cbauthimpl.EaRKey, error) {
	keyInfo, err := em.keyStore.getKeyInfo(keyType, bucketUUID)
	if err != nil {
		return nil, fmt.Errorf("encryptionManager: failed to get key info "+
			"for bucket %s: %w", bucketUUID, err)
	}

	// if there is no active key for the bucket, return nil indicating that encryption
	// is not enabled for the bucket
	if keyInfo.ActiveKeyId == "" {
		return nil, nil
	}

	// Return the active key for the bucket
	for _, key := range keyInfo.Keys {
		if key.Id == keyInfo.ActiveKeyId {
			return &key, nil
		}
	}

	return nil, fmt.Errorf("encryptionManager: active key not found for "+
		"bucket: %s", bucketUUID)
}

// obtain the key with the given ID for the given bucket and key type
func (em *encryptionManager) getKeyById(keyType, bucketUUID string, keyId string) (*cbauthimpl.EaRKey, error) {
	// if keyId is empty, return nil indicating that encryption is not enabled for the bucket
	if keyId == "" {
		return nil, nil
	}

	keyInfo, err := em.keyStore.getKeyInfo(keyType, bucketUUID)
	if err != nil {
		return nil, fmt.Errorf("encryptionManager: failed to get key info for "+
			"bucket %s: %w", bucketUUID, err)
	}

	for _, key := range keyInfo.Keys {
		if key.Id == keyId {
			return &key, nil
		}
	}

	return nil, fmt.Errorf("encryptionManager: key with ID %s not found for "+
		"bucket %s", keyId, bucketUUID)
}

// -------------------------- bleve hooks -------------------------------

// hook used by bleve to obtain a writer callback for encrypting data.
// The callback bucket name and context from the path provided
func (em *encryptionManager) bleveWriterHook(path []byte) (
	string, func(data []byte) []byte, error) {
	if path == nil || len(path) == 0 {
		return "", emptyWriterCallback(), nil
	}

	// process the path to obtain the key type, bucket name and context for encryption
	keyType, bucketName, context, pindexName, err := processPath(string(path))
	if err != nil {
		return "", nil, err
	}

	// obtain the bucket UUID for the bucket name
	bucketUUID, err := em.bucketStore.getUUIDforBucket(bucketName)
	if err != nil {
		return "", nil, fmt.Errorf("failed to get bucket UUID for bucket %s: %w",
			bucketName, err)
	}

	// create and return the writer callback for encrypting data with the obtained key type, bucket UUID and context
	return em.newWriter(keyType, bucketUUID, context, pindexName)
}

// hook used by bleve to obtain a reader callback for decrypting data. The callback
// obtains the bucket name and context from the path provided
func (em *encryptionManager) bleveReaderHook(keyId string, path []byte) (
	func(data []byte) ([]byte, error), error) {
	// if the path or keyId is empty, return a reader callback that returns the data as is without decryption
	if path == nil || len(path) == 0 || keyId == "" {
		return emptyReaderCallback(), nil
	}

	// process the path to obtain the key type, bucket name and context for decryption
	keyType, bucketName, context, _, err := processPath(string(path))
	if err != nil {
		return nil, err
	}

	// obtain the bucket UUID for the bucket name
	bucketUUID, err := em.bucketStore.getUUIDforBucket(bucketName)
	if err != nil {
		return nil, fmt.Errorf("failed to get bucket UUID for bucket %s: %w",
			bucketName, err)
	}

	// create and return the reader callback for decrypting data with the obtained key type, bucket UUID, key ID and context
	return em.newReader(keyType, bucketUUID, keyId, context)
}

// -------------------------- reader and writer callback creators -----------------------

// generate a cipher block for AES-256-GCM encryption using the provided key and context
func (em *encryptionManager) generateAES256GCMCipherBlock(key []byte,
	context string) (cipher.AEAD, error) {
	// derive a 256-bit key from the provided key and context using OpenSSL's KBKDF
	derivedKey := make([]byte, 32)
	derivedKey, err := gocbcrypto.OpenSSLKBKDFDeriveKey(key, searchEncryptionContext,
		[]byte(context), derivedKey, "SHA2-256", "")
	if err != nil {
		return nil, err
	}

	// create a new AES cipher block using the derived key
	block, err := aes.NewCipher(derivedKey)
	if err != nil {
		return nil, fmt.Errorf("encryptionManager: failed to create AES "+
			"cipher: %w", err)
	}

	// create a new GCM cipher mode instance using the AES block cipher
	aesgcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("encryptionManager: failed to create AES "+
			"GCM: %w", err)
	}

	return aesgcm, nil
}

// make a writer callback for the given cipher, key and context
func (em *encryptionManager) makeWriterCallback(cipher string, key []byte,
	context string) (func(data []byte) []byte, error) {

	switch cipher {
	case aes256gcmCipher:
		// generate a cipher block for AES-256-GCM encryption using the provided key and context
		aesgcm, err := em.generateAES256GCMCipherBlock(key, context)
		if err != nil {
			return nil, err
		}

		// generate a random nonce for encryption. The nonce will be
		// incremented for each encryption operation ensuring uniqueness
		nonce := make([]byte, noncelength)
		if _, err := rand.Read(nonce); err != nil {
			return nil, fmt.Errorf("failed to generate random nonce: %w", err)
		}

		writerCallback := func(data []byte) []byte {
			// increment the nonce for each encryption operation to ensure uniqueness
			for i := len(nonce) - 1; i >= 0; i-- {
				if nonce[i] < 255 {
					nonce[i]++
					break
				}
				nonce[i] = 0
			}
			// encrypt the data using AES-256-GCM with the generated nonce
			ciphertext := aesgcm.Seal(nil, nonce, data, nil)
			// append the nonce to the end of the ciphertext for use in decryption
			result := append(ciphertext, nonce...)
			return result
		}

		return writerCallback, nil
	default:
		return func(data []byte) []byte {
			return data
		}, nil
	}
}

// make a reader callback for the given cipher, key and context
func (em *encryptionManager) makeReaderCallback(cipher string, key []byte,
	context string) (func(data []byte) ([]byte, error), error) {

	switch cipher {
	case aes256gcmCipher:
		// generate a cipher block for AES-256-GCM encryption using the provided key and context
		aesgcm, err := em.generateAES256GCMCipherBlock(key, context)
		if err != nil {
			return nil, err
		}

		readerCallback := func(data []byte) ([]byte, error) {
			if len(data) < noncelength {
				return nil, fmt.Errorf("ciphertext too short")
			}

			// extract the nonce from the end of the data
			nonce := data[len(data)-noncelength:]
			ciphertext := data[:len(data)-noncelength]

			// decrypt the data using AES-256-GCM with the extracted nonce
			plaintext, err := aesgcm.Open(nil, nonce, ciphertext, nil)
			if err != nil {
				return nil, fmt.Errorf("failed to decrypt data: %w", err)
			}

			return plaintext, nil
		}

		return readerCallback, nil
	default:
		return func(data []byte) ([]byte, error) {
			return data, nil
		}, nil
	}
}

// ------------------------- key store implementation -----------------------

const keysInUseCacheFrequency = time.Hour

// keyStore is responsible for managing encryption keys.
// Includes caching master keys, obtaining current active keys,
// searching keys by ids, maintaining a cache for all keys
// currently in use and monitoring for changes in active keys.
type keyStore struct {
	mgr *cbgt.Manager

	// store of all master keys, keyed by keyType+bucketUUID
	keysLock sync.RWMutex
	keys     map[string]*cbauth.EncrKeysInfo

	// cache of keys currently in use, keyed by keyType+bucketUUID.
	// recompiled every keysInUseCacheFrequency duration by scanning
	// all disk files for keys in use
	keysInUseCache atomic.Pointer[map[string]map[string]struct{}]

	// cache of keys distributed since last keys in use cache refresh,
	// keyed by keyType+bucketUUID. This is needed to ensure that keys
	// distributed after the last cache refresh are included in the keys
	// in use until the next refresh happens.
	newKeysLock sync.RWMutex
	newKeys     map[string]map[string]struct{}

	// signals the monitor to refresh the keys in use cache outside of its
	// regular interval.
	refreshCh chan struct{}

	// keys imported with file-copied pindexes. ns_server garbage collects
	// keys as part of the import itself, while the copied pindex can only be
	// scanned for keys in use once it is opened, after the import. These keys
	// are reported in use from before the import until a keys in use refresh
	// has read the pindex's opened index, or the import fails, or the pindex
	// is removed (MB-76253).
	importedKeysLock sync.Mutex
	importedKeys     map[string]map[string]map[string]uint64
	// incremented by every addImportedKeys
	importedKeysGen uint64
}

// Initializes the key store and starts the monitor for active keys.
func newKeyStore(mgr *cbgt.Manager) *keyStore {
	ks := &keyStore{
		keys:         make(map[string]*cbauth.EncrKeysInfo),
		newKeys:      make(map[string]map[string]struct{}),
		refreshCh:    make(chan struct{}, 1),
		importedKeys: make(map[string]map[string]map[string]uint64),
		mgr:          mgr,
	}
	ks.keysInUseCache.Store(&map[string]map[string]struct{}{})

	go ks.startMonitor()

	return ks
}

// obtain the key info for the given key type and bucket UUID.
// get key from cbauth on cache miss and update the cache.
func (ks *keyStore) getKeyInfo(keyType, bucketUUID string) (*cbauth.EncrKeysInfo,
	error) {
	var keyInfo *cbauth.EncrKeysInfo
	// check cache first for key information
	ks.keysLock.RLock()
	keyInfo = ks.keys[keyType+bucketUUID]
	ks.keysLock.RUnlock()

	// if not present, obtain key information from cbauth
	if keyInfo == nil {
		keyData := cbauth.KeyDataType{
			TypeName:   keyType,
			BucketUUID: bucketUUID,
		}

		// create a context with timeout to ensure a non infinite wait time
		ctx, cancel := context.WithTimeout(context.Background(), getKeyTimeout)
		defer cancel()

		// block and wait for cbauth to return the keys. Failure to obtain keys
		// is a critical error and may cause operations to fail
		var err error
		keyInfo, err = cbauth.GetEncryptionKeysBlocking(ctx, keyData)
		if err != nil {
			return nil, fmt.Errorf("keyStore: failed to get encryption keys for bucket %s: %w",
				bucketUUID, err)
		}

		// update the cache with the new key information
		ks.updateMasterKey(bucketUUID, keyType, keyInfo)
	}

	return keyInfo, nil
}

// set the new key in the newKeys cache to ensure it is included in the keys in use
func (ks *keyStore) setNewKey(keyType, bucketUUID string, keyId string) {
	ks.newKeysLock.Lock()
	if _, exists := ks.newKeys[keyType+bucketUUID]; !exists {
		ks.newKeys[keyType+bucketUUID] = make(map[string]struct{})
	}
	ks.newKeys[keyType+bucketUUID][keyId] = struct{}{}
	ks.newKeysLock.Unlock()
}

// starts a monitor that refreshes the keys in use cache at a regular interval,
// and whenever a refresh is requested.
func (ks *keyStore) startMonitor() {
	// monitor is paused until initial load is done to
	// avoid improper cache updates when keys are loaded
	// on demand during booting
	ks.waitPreLoad()

	// pindexes registered while booting are covered by the initial refresh
	select {
	case <-ks.refreshCh:
	default:
	}
	ks.refreshKeysInUseCache()

	// refresh keys in use cache at a regular interval to
	// ensure correctness
	ticker := time.NewTicker(keysInUseCacheFrequency)
	defer ticker.Stop()

	// runs forever, regardless of whether encryption is enabled
	for {
		select {
		case <-ticker.C:
			ks.refreshKeysInUseCache()
		case <-ks.refreshCh:
			ks.refreshKeysInUseCache()
		}
	}
}

// requests the monitor to refresh the keys in use cache. Never blocks, so it
// is safe to call while holding the cbgt manager lock. A request made while
// one is already pending is merged into it.
func (ks *keyStore) requestRefresh() {
	select {
	case ks.refreshCh <- struct{}{}:
	default:
	}
}

// waits for manager to finish loading data dir before starting monitor
// ensuring all pindexes are registered
func (ks *keyStore) waitPreLoad() {
	// initialize a ticker with an arbitrary frequency
	// to check if loading is done
	preLoadTicker := time.NewTicker(5 * time.Second)
	defer preLoadTicker.Stop()

	// wait until loading is done before starting the monitor to avoid
	// improper cache updates when keys are loaded on demand during booting
	for {
		select {
		case <-preLoadTicker.C:
			if ks.mgr != nil && ks.mgr.BootingDone() {
				return
			}
		}
	}
}

// refreshes keys in use cache by scanning all disk files and then
// combining with any new keys distributed since last refresh to
// ensure an up to date list of keys in use.
func (ks *keyStore) refreshKeysInUseCache() {
	if ks.mgr == nil {
		log.Printf("keyStore: manager is not initialized, cannot refresh " +
			"keys in use cache")
		return
	}

	// if booting is not done, we still refresh the cache, but
	// we will be unable to accuratly judge if the keys in use
	// are present since pindexes are still being loaded and registered
	if !ks.mgr.BootingDone() {
		log.Printf("keyStore: Load in progress, keys in use cache " +
			"update skipped")
	}

	// keys imported up to this point, for the pindexes whose opened index this
	// refresh reads, are covered by it.
	importedGen := ks.importedKeysGeneration()

	// get the current list of pindexes
	curKeyMap := make(map[string]map[string]struct{})
	_, pIndexes := ks.mgr.CurrentMaps()

	// pindexes whose opened bleve index was read by this refresh
	read := make(map[string]struct{}, len(pIndexes))

	// obtain keys in use from all pindexes as well as their meta files
	// all errors are logged and skipped to ensure keys refresh still completes
	for _, pIndex := range pIndexes {
		if _, exists := curKeyMap[bucketKeyType+pIndex.SourceUUID]; !exists {
			curKeyMap[bucketKeyType+pIndex.SourceUUID] = make(map[string]struct{})
		}
		_, bdest, _, err := bleveIndex(pIndex)
		if err != nil {
			log.Printf("keyStore: failed to get bleve index for pindex %s: %v",
				pIndex.Name, err)
			continue
		}

		// obtain keys in use from the bleve index
		keysInUse, err := bdest.fileWriterIDsInUse()
		if err != nil {
			log.Printf("keyStore: failed to get writer ids in use for pindex %s: %v",
				pIndex.Name, err)
			continue
		}
		// nil ids mean no opened index was read: the dest is closed, or still
		// holds the no-op index of a file copy in progress. An opened bleve
		// index always reports at least its meta file's writer id.
		if keysInUse != nil {
			read[pIndex.Name] = struct{}{}
		}

		for key := range keysInUse {
			curKeyMap[bucketKeyType+pIndex.SourceUUID][key] = struct{}{}
		}

		path := pIndex.Path
		if path == "" {
			log.Printf("keyStore: empty path for pindex %s, skipping keys "+
				"in use cache update", pIndex.Name)
			continue
		}

		// obtain keys in use from the meta files not tracked by bleve
		for _, metaFile := range []string{"PINDEX_BLEVE_META", "PINDEX_META"} {
			pathMeta := filepath.Join(path, metaFile)
			_, metaId, err := encryptionManagerInstance.decryptAndReadFile(pathMeta)
			if err != nil {
				log.Printf("keyStore: failed to read meta file %s for pindex %s: %v",
					metaFile, pIndex.Name, err)
				continue
			}

			curKeyMap[bucketKeyType+pIndex.SourceUUID][metaId] = struct{}{}
		}
	}

	if curKeyMap[otherKeyType] == nil {
		curKeyMap[otherKeyType] = make(map[string]struct{})
	}

	// also obtain keys in use from other on disk files like recovery plans
	planPIndexesPath := filepath.Join(ks.mgr.DataDir(), "planPIndexes")
	files, err := os.ReadDir(planPIndexesPath)
	if err == nil {
		for _, file := range files {
			path := filepath.Join(planPIndexesPath, file.Name())
			_, metaId, err := encryptionManagerInstance.decryptAndReadFile(path)
			if err != nil {
				log.Printf("keyStore: failed to read planPIndexes meta file at path %s: %v",
					path, err)
				continue
			}

			curKeyMap[otherKeyType][metaId] = struct{}{}
		}
	}

	// also obtain keys in use from the search history log. Each line in the
	// log is independently encrypted and carries its own key id, so all
	// distinct key ids (including the empty key id for legacy plaintext
	// lines) are added.
	if search_history.Service != nil {
		ids, err := search_history.Service.KeyIdsInUse()
		if err != nil {
			log.Printf("keyStore: failed to scan search history keys: %v", err)
		} else {
			for id := range ids {
				curKeyMap[otherKeyType][id] = struct{}{}
			}
		}
	}

	// combine keys obtained with all keys distributed since the last refresh
	// to ensure correctness of the cache
	ks.newKeysLock.Lock()
	for identifier, keys := range ks.newKeys {
		if _, exists := curKeyMap[identifier]; !exists {
			curKeyMap[identifier] = make(map[string]struct{})
		}
		for key := range keys {
			curKeyMap[identifier][key] = struct{}{}
		}
	}
	// reset the new keys cache after consuming to avoid unbounded growth
	ks.newKeys = make(map[string]map[string]struct{})
	ks.newKeysLock.Unlock()

	// update the keys in use cache with the new list of keys in use
	ks.keysInUseCache.Store(&curKeyMap)

	// the cache now holds the keys in use by the opened indexes that were read,
	// so the keys imported with them no longer need reporting separately.
	ks.releaseImportedKeys(read, 0, importedGen)
}

// returns the file writer ids in use by the dest's bleve index. The read lock
// is held so the janitor cannot close the index mid-read, as it may when a
// rebalance removes the pindex (MB-75560)
func (t *BleveDest) fileWriterIDsInUse() (map[string]struct{}, error) {
	t.m.RLock()
	defer t.m.RUnlock()

	if cIndex, ok := t.bindex.(bleve.IndexWithCallbacks); ok {
		return cIndex.FileWriterIDsInUse()
	}
	return nil, nil
}

// quick function to combine keys from newKeys cache and current keys in use cache
// used by cbauth callback for quick but accurate retrieval of keys in use
func (ks *keyStore) getKeysInUse(keyType, bucketUUID string) (map[string]struct{}, error) {
	if ks.mgr == nil {
		return nil, fmt.Errorf("keyStore: manager is not initialized, cannot " +
			"get keys in use")
	}

	// if booting is not done, we will be unable to accuratly judge if the keys in use
	// are present since pindexes are still being loaded and registered
	// user is expected to retry after some time if the information is still needed
	if !ks.mgr.BootingDone() {
		return nil, fmt.Errorf("keyStore: data dir load in progress, keys in " +
			"use retrieval might be inaccurate")
	}

	// combine keys from the new keys cache and the current keys in use cache to
	// ensure an up to date list of keys in use
	keysMap := make(map[string]struct{})
	ks.newKeysLock.RLock()
	newKeys := ks.newKeys[keyType+bucketUUID]
	if newKeys != nil {
		for keyId := range newKeys {
			keysMap[keyId] = struct{}{}
		}
	}
	ks.newKeysLock.RUnlock()

	keysInUse := (*ks.keysInUseCache.Load())[keyType+bucketUUID]
	if keysInUse != nil {
		for keyId := range keysInUse {
			keysMap[keyId] = struct{}{}
		}
	}

	// keys imported with file-copied pindexes that the cache may not cover yet
	ks.addImportedKeysInUse(keyType+bucketUUID, keysMap)

	return keysMap, nil
}

// adds the keys imported with file-copied pindexes for identifier to keysMap
func (ks *keyStore) addImportedKeysInUse(identifier string,
	keysMap map[string]struct{}) {
	ks.importedKeysLock.Lock()
	for _, keyIds := range ks.importedKeys[identifier] {
		for keyId := range keyIds {
			keysMap[keyId] = struct{}{}
		}
	}
	ks.importedKeysLock.Unlock()
}

// starts reporting keyIds in use for the file-copied pindex. Must be called
// before the keys are imported. Returns the generation the keys were added at.
func (ks *keyStore) addImportedKeys(pindexName, keyType, bucketUUID string,
	keyIds []string) uint64 {
	ks.importedKeysLock.Lock()
	defer ks.importedKeysLock.Unlock()

	ks.importedKeysGen++
	identifier := keyType + bucketUUID
	if ks.importedKeys[identifier] == nil {
		ks.importedKeys[identifier] = make(map[string]map[string]uint64)
	}
	if ks.importedKeys[identifier][pindexName] == nil {
		ks.importedKeys[identifier][pindexName] = make(map[string]uint64,
			len(keyIds))
	}
	for _, keyId := range keyIds {
		ks.importedKeys[identifier][pindexName][keyId] = ks.importedKeysGen
	}
	return ks.importedKeysGen
}

// returns the generation of the latest imported keys
func (ks *keyStore) importedKeysGeneration() uint64 {
	ks.importedKeysLock.Lock()
	defer ks.importedKeysLock.Unlock()
	return ks.importedKeysGen
}

// stops reporting the keys imported with the given pindexes in use, if they
// were added at a generation from fromGen to toGen inclusive
func (ks *keyStore) releaseImportedKeys(pindexNames map[string]struct{},
	fromGen, toGen uint64) {
	ks.importedKeysLock.Lock()
	for identifier, pindexKeys := range ks.importedKeys {
		for pindexName := range pindexNames {
			keyIds := pindexKeys[pindexName]
			for keyId, gen := range keyIds {
				if gen >= fromGen && gen <= toGen {
					delete(keyIds, keyId)
				}
			}
			if keyIds != nil && len(keyIds) == 0 {
				delete(pindexKeys, pindexName)
			}
		}
		if len(pindexKeys) == 0 {
			delete(ks.importedKeys, identifier)
		}
	}
	ks.importedKeysLock.Unlock()
}

// returns the key id of a key file imported with a file-copied pindex. Key
// files are named <keyId>.key.<n>, with a "_KEY" suffix while in transfer.
func keyIdFromKeyFileName(name string) string {
	name = strings.TrimSuffix(name, "_KEY")
	keyId, _, _ := strings.Cut(name, ".")
	return keyId
}

func (ks *keyStore) getAllKeysInUse() (map[string][]string, error) {
	ks.keysLock.RLock()
	keyIdentifiers := make([]string, 0, len(ks.keys))
	for identifier := range ks.keys {
		keyIdentifiers = append(keyIdentifiers, identifier)
	}
	ks.keysLock.RUnlock()

	keysMap := make(map[string][]string, len(keyIdentifiers))

	for _, identifier := range keyIdentifiers {
		keyType := otherKeyType
		bucketUUID := ""
		if identifier != otherKeyType {
			keyType = bucketKeyType
			bucketUUID = strings.TrimPrefix(identifier, bucketKeyType)
		}

		keysInUse, err := ks.getKeysInUse(keyType, bucketUUID)
		if err != nil {
			return nil, fmt.Errorf("keyStore: failed to get keys in use for identifier %s: %w",
				identifier, err)
		}

		keys := make([]string, 0, len(keysInUse))
		for keyId := range keysInUse {
			keys = append(keys, keyId)
		}
		keysMap[keyType+" "+bucketUUID] = keys
	}

	return keysMap, nil
}

// updates the master key cache with the given key information for the specified bucket and key type.
func (ks *keyStore) updateMasterKey(bucketUUID, keyType string,
	keyInfo *cbauth.EncrKeysInfo) {
	ks.keysLock.Lock()
	ks.keys[keyType+bucketUUID] = keyInfo
	ks.keysLock.Unlock()
}

// ------------------------- bucket store implementation -----------------------

// This store can be used to map bucket names to UUIDs.
// updated only on demand when a pindex is created/deleted
type bucketStore struct {
	mgr *cbgt.Manager

	bucketLock    sync.RWMutex
	bucketUUIDMap map[string]string
}

func newBucketStore(mgr *cbgt.Manager) *bucketStore {
	return &bucketStore{
		bucketUUIDMap: make(map[string]string),
		mgr:           mgr,
	}
}

// ---------------------- pindex source store implementation -------------------

// This store caches per pindex info - the source (bucket) name and the
// zap segment version. The info is immutable for the lifetime of a pindex.
// Only successful resolutions are cached; a pindex that cannot be
// resolved (e.g. its index was deleted while files are still being
// flushed) falls through to a cfg lookup on every call.
type pindexSourceStore struct {
	mgr *cbgt.Manager

	sourceLock    sync.RWMutex
	pindexInfoMap map[string]pindexInfo
}

type pindexInfo struct {
	sourceName     string
	segmentVersion int
}

// zap segments older than v17 carry no file writer id and are always
// written unencrypted. Every file of such a pindex is kept unencrypted.
func (pi pindexInfo) encryptable() bool {
	return pi.segmentVersion >= bleveHierarchicalNestedBinaryVectorGeoV2ZapVersion
}

func newPIndexSourceStore(mgr *cbgt.Manager) *pindexSourceStore {
	return &pindexSourceStore{
		pindexInfoMap: make(map[string]pindexInfo),
		mgr:           mgr,
	}
}

// drops all cached mappings. Entries are immutable, so this is purely
// to release entries stranded by index definition changes - each
// create/update/delete mints new pindex names, leaving the old names
// unreachable.
func (ps *pindexSourceStore) reset() {
	ps.sourceLock.Lock()
	ps.pindexInfoMap = make(map[string]pindexInfo)
	ps.sourceLock.Unlock()
}

// returns the source (bucket) name for the given pindex name
func (ps *pindexSourceStore) getSourceNameForPIndex(pindexName string) (
	string, error) {
	info, err := ps.getPIndexInfo(pindexName)
	if err != nil {
		return "", err
	}
	return info.sourceName, nil
}

// returns the info for the given pindex name, checking the cache first
// and resolving via the manager on a miss
func (ps *pindexSourceStore) getPIndexInfo(pindexName string) (
	pindexInfo, error) {
	// check cache first for the pindex info
	ps.sourceLock.RLock()
	info, ok := ps.pindexInfoMap[pindexName]
	ps.sourceLock.RUnlock()

	// if not present, resolve via the manager and refresh the cache
	if !ok {
		var err error
		info, err = ps.resolvePIndexInfo(pindexName)
		if err != nil {
			return pindexInfo{}, err
		}

		ps.sourceLock.Lock()
		ps.pindexInfoMap[pindexName] = info
		ps.sourceLock.Unlock()
	}
	return info, nil
}

// resolves the info for a pindex from the manager's metadata, without
// consulting the cache
func (ps *pindexSourceStore) resolvePIndexInfo(pindexName string) (
	pindexInfo, error) {
	var sourceName, indexParams string

	// might be available in memory if the pindex is registered, so check that first
	if pindex := ps.mgr.GetPIndex(pindexName); pindex != nil &&
		pindex.SourceName != "" {
		sourceName, indexParams = pindex.SourceName, pindex.IndexParams
	} else {
		// fallback for pindexes not yet registered. Note that this path hits
		// the cfg, and failures are not cached - a pindex that cannot be
		// resolved pays this cfg lookup on every call
		indexName, err := ps.mgr.GetIndexNameForPIndex(pindexName)
		if err != nil {
			return pindexInfo{}, err
		}

		indexDef, _, err := ps.mgr.GetIndexDef(indexName, false)
		if err != nil {
			// Force a full check in case the index def is not loaded yet
			indexDef, _, err = ps.mgr.GetIndexDef(indexName, true)
			if err != nil {
				return pindexInfo{}, err
			}
		}
		sourceName, indexParams = indexDef.SourceName, indexDef.Params
	}

	var params struct {
		Store struct {
			SegmentVersion float64 `json:"segmentVersion"`
		} `json:"store"`
	}
	err := json.Unmarshal([]byte(indexParams), &params)
	if err != nil {
		return pindexInfo{}, fmt.Errorf("failed to parse index params for "+
			"pindex %s: %w", pindexName, err)
	}

	segmentVersion := int(params.Store.SegmentVersion)
	if segmentVersion == 0 {
		segmentVersion = bleveLegacyZapVersion
	}

	return pindexInfo{
		sourceName:     sourceName,
		segmentVersion: segmentVersion,
	}, nil
}

// splitPathComponents cleans p and splits it on sep, independent of platform.
func splitPathComponents(p string, sep rune) []string {
	return strings.Split(filepath.Clean(p), string(sep))
}

// clean disk path and obtain key type, bucket name, context for encryption
// and the pindex name, empty if the path is not a pindex path
func processPath(p string) (string, string, string, string, error) {
	if p == "" {
		return "", "", "", "", fmt.Errorf("empty path provided")
	}

	// clean the path to ensure consistent processing and
	// split into components for analysis
	parts := splitPathComponents(p, os.PathSeparator)
	if len(parts) == 0 {
		return "", "", "", "", fmt.Errorf("invalid path provided: %s", p)
	}

	// process the components from the file name first to ensure we
	// do not capture system directories that are not transferrable across
	// multiple nodes in situations like rebalances
	for i := len(parts) - 1; i >= 0; i-- {
		if parts[i] == "" {
			continue
		}

		// check if a pindex name can be obtained from the path component,
		// without triggering a full check of the cfg.
		pindexName, err := encryptionManagerInstance.mgr.GetPIndexName(
			parts[i], false)
		// if present, we assume this is a pindex path. key type will be
		// a bucket key and context is the filename and directories after
		// the pindex name
		if err == nil && pindexName != "" {
			bucketName, _ := getKeyspaceFromScopedIndexName(pindexName)
			if bucketName == "" {
				bucketName, err = nonScopedIndexSourceName(pindexName)
				if err != nil {
					return "", "", "", "", fmt.Errorf("invalid pindex name extracted: %s from path: %s, err: %v",
						pindexName, p, err)
				}
			}
			context := normalizePathContext(strings.Join(parts[i+1:], "/"))
			return bucketKeyType, bucketName, context, pindexName, nil
		}

		// if the path component is a recover plan or a search history directory,
		// we will use the "other" key type and context is the filename and
		// the directories after the the current path component.
		if pathIsRecoveryPlan(parts[i]) || pathIsSearchHistory(parts[i]) {
			context := normalizePathContext(strings.Join(parts[i+1:], "/"))
			return otherKeyType, "", context, "", nil
		}
	}

	return "", "", "", "", fmt.Errorf("no valid pindex, recovery plan, "+
		"or search history found in path: %s", p)
}

// for non-scoped indexes, the pindex name does not contain the bucket
// name, so we need to obtain the source name from the index definition
func nonScopedIndexSourceName(pindexName string) (string, error) {
	return encryptionManagerInstance.pindexSourceStore.
		getSourceNameForPIndex(pindexName)
}

// check if the path component is the recovery plan directory
func pathIsRecoveryPlan(s string) bool {
	if s == "planPIndexes" {
		return true
	}
	return false
}

// check if the path component is the search history directory
func pathIsSearchHistory(s string) bool {
	if s == "search_history" {
		return true
	}
	return false
}

// normalizePathContext canonicalizes temporary rewrite paths back to the
// original logical path context. Re-encryption writes "<path>temp" files and
// then renames them over the original; both paths must derive the same key.
func normalizePathContext(context string) string {
	if strings.HasSuffix(context, "temp") {
		return strings.TrimSuffix(context, "temp")
	}
	return context
}

// get the uuid for bucket name
// hit pools/default endpoint on cache miss to get an updated bucket list
func (bs *bucketStore) getUUIDforBucket(bucketName string) (string, error) {
	if bucketName == "" {
		return "", nil
	}

	// check cache first for bucket UUID
	bs.bucketLock.RLock()
	uuid := bs.bucketUUIDMap[bucketName]
	bs.bucketLock.RUnlock()

	// if not present, hit pools/default to get an updated bucket list
	// and refresh the cache
	if uuid == "" {
		err := bs.refreshBucketUUIDMap()
		if err != nil {
			return "", err
		}

		bs.bucketLock.RLock()
		uuid = bs.bucketUUIDMap[bucketName]
		bs.bucketLock.RUnlock()

		if uuid == "" {
			return "", fmt.Errorf("bucketStore: bucket UUID not found "+
				"for bucket name: %s",
				bucketName)
		}
	}
	return uuid, nil
}

// refreshes bucket name to UUID map by hitting pools/default endpoint and parsing
// the bucket list. This is called on cache miss when trying to obtain UUID for
// a bucket name. It is also called when a pindex is created to ensure that the
// new bucket is included in the map.
func (bs *bucketStore) refreshBucketUUIDMap() error {
	url := bs.mgr.Server() + "/pools/default/buckets"
	u, err := cbgt.CBAuthURL(url)
	if err != nil {
		return fmt.Errorf("bucketStore: failed to parse URL %s: %w", url, err)
	}

	req, err := http.NewRequest("GET", u, nil)
	if err != nil {
		return fmt.Errorf("bucketStore: failed to create request for "+
			"bucket info: %w", err)
	}

	resp, err := cbgt.HttpClient().Do(req)
	if err != nil {
		return fmt.Errorf("bucketStore: failed to get bucket info: %w", err)
	}
	defer resp.Body.Close()

	respBuf, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("bucketStore: failed to read bucket info "+
			"response body: %w", err)
	}
	if len(respBuf) == 0 {
		return fmt.Errorf("bucketStore: empty response body when " +
			"getting bucket info")
	}

	var buckets []struct {
		Name string `json:"name"`
		UUID string `json:"uuid"`
	}

	err = UnmarshalJSON(respBuf, &buckets)
	if err != nil {
		return fmt.Errorf("bucketStore: failed to unmarshal bucket "+
			"info response: %w", err)
	}

	bucketMap := make(map[string]string)
	for _, bucket := range buckets {
		bucketMap[bucket.Name] = bucket.UUID
	}

	bs.bucketLock.Lock()
	bs.bucketUUIDMap = bucketMap
	bs.bucketLock.Unlock()

	return nil
}

// ------------------------- file io implementations ---------------------------------

// creates a new writer callback for the given key type, bucket UUID and context.
// pindexName is the pindex the file belongs to, empty for non pindex files.
func (em *encryptionManager) newWriter(keyType, bucketUUID string, context string,
	pindexName string) (string, func(data []byte) []byte, error) {

	key, err := em.getKey(keyType, bucketUUID)
	if err != nil {
		return "", nil, err
	}

	// if no key is present for the bucket and key type, we return an empty writer callback
	// that does not modify the data, and an empty key ID. This allows files to be written
	// without encryption if no key is configured, while still supporting encryption for buckets
	// that have keys configured.
	if key == nil {
		return "", emptyWriterCallback(), nil
	}

	// files of a pindex that cannot be encrypted are written unencrypted.
	// The empty key is recorded like any other key in use, so the
	// unencrypted data is reported before the next keys in use refresh.
	if pindexName != "" {
		info, err := em.pindexSourceStore.getPIndexInfo(pindexName)
		if err == nil && !info.encryptable() {
			em.keyStore.setNewKey(keyType, bucketUUID, "")
			return "", emptyWriterCallback(), nil
		}
	}

	// send a call to the key store for every key being used for creating callbacks
	em.keyStore.setNewKey(keyType, bucketUUID, key.Id)

	// create a writer callback with the key material and the context
	callback, err := em.makeWriterCallback(key.Cipher, []byte(key.Key), context)
	if err != nil {
		return "", nil, err
	}

	return key.Id, callback, nil
}

// returns a writer callback that does not modify the data
func emptyWriterCallback() func(data []byte) []byte {
	return func(data []byte) []byte {
		return data
	}
}

// writes the given data to the given path with encryption, and returns the key ID used for encryption
func (em *encryptionManager) encryptAndWriteFile(path string, data []byte, perm os.FileMode) (string, error) {
	// process the path to obtain the key type, bucket name and context for encryption
	keyType, bucket, context, pindexName, err := processPath(path)
	if err != nil {
		return "", fmt.Errorf(
			"encryptionManager: failed to process path for encryption: %w", err)
	}

	// get the bucket UUID for the bucket name
	bucketUUID, err := encryptionManagerInstance.bucketStore.getUUIDforBucket(bucket)
	if err != nil {
		return "", fmt.Errorf(
			"encryptionManager: failed to get bucket UUID for bucket %s: %w",
			bucket, err)
	}

	// create a writer callback for the key type, bucket UUID and context
	id, writerCallback, err := encryptionManagerInstance.newWriter(
		keyType, bucketUUID, context, pindexName)
	if err != nil {
		return "", fmt.Errorf(
			"encryptionManager: failed to create writer callback: %w", err)
	}

	// use the writer callback to encrypt the data, and append the key ID and its
	// length to the end of the file for decryption later
	data = writerCallback(data)

	// if the id is not empty, we append the key ID and its length to the end of the
	// file data to preserve json format
	if id != "" {
		data = append(data, []byte(id)...)
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(id)))
		data = append(data, lenBuf[:]...)
	}

	// write the encrypted data to the file
	err = os.WriteFile(path, data, perm)
	if err != nil {
		return "", fmt.Errorf(
			"encryptionManager: failed to write file with encryption: %w", err)
	}

	return id, nil
}

// returns a reader callback for the given key type, bucket UUID, key ID and context by retrieving the key material
// for the key ID and creating a reader callback with the key material and context. If the key ID is empty or no key is found
// for the key ID, an empty reader callback that does not modify the data is returned.
func (em *encryptionManager) newReader(keyType, bucketUUID, keyID, context string) (
	func(data []byte) ([]byte, error), error) {
	// get the key material for the key ID from the key store
	key, err := em.getKeyById(keyType, bucketUUID, keyID)
	if err != nil {
		return nil, err
	}

	// if no key is found for the key ID, we return an empty reader callback that does not modify the data
	if key == nil {
		return emptyReaderCallback(), nil
	}

	// create a reader callback with the key material and the context
	return em.makeReaderCallback(key.Cipher, []byte(key.Key), context)
}

// returns a reader callback that does not modify the data
func emptyReaderCallback() func(data []byte) ([]byte, error) {
	return func(data []byte) ([]byte, error) {
		return data, nil
	}
}

// reads the file at the given path which may be encrypted and returns the file data
// along with the key ID used for encryption if the file is encrypted.
// If the file is not encrypted, the key ID will be empty.
func (em *encryptionManager) decryptAndReadFile(path string) ([]byte, string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, "", fmt.Errorf(
			"encryptionManager: failed to read file with encryption: %w", err)
	}

	// first attempt to unmarshal the file data as JSON. If it succeeds,
	// we assume the file is not encrypted and return the data as is.
	var tempJSON map[string]interface{}
	err = json.Unmarshal(data, &tempJSON)
	if err == nil {
		return data, "", nil
	}

	// if unmarshalling fails, we assume the file is encrypted and attempt to process the path
	// to obtain the key type, bucket name and context for decryption
	keyType, bucket, context, _, err := processPath(path)
	if err != nil {
		return nil, "", fmt.Errorf(
			"encryptionManager: failed to process path for decryption: %w", err)
	}

	// the last 4 bytes of the file contain the length of the key ID,
	// and the bytes before that contain the key ID itself.
	if len(data) < 4 {
		return nil, "", fmt.Errorf(
			"encryptionManager: file data too short to contain encryption metadata")
	}
	keyIDLen := binary.BigEndian.Uint32(data[len(data)-4:])
	if len(data) < int(4+keyIDLen) {
		return nil, "", fmt.Errorf(
			"encryptionManager: file data too short to contain key ID")
	}

	// extract the key ID from the file data using the length obtained from the last 4 bytes
	keyID := string(data[len(data)-4-int(keyIDLen) : len(data)-4])
	bucketUUID, err := encryptionManagerInstance.bucketStore.getUUIDforBucket(bucket)
	if err != nil {
		return nil, "", fmt.Errorf(
			"encryptionManager: failed to get bucket UUID for bucket %s: %w",
			bucket, err)
	}

	// create a reader callback for the key type, bucket UUID, key ID and context,
	// and use it to decrypt the file data
	readerCallback, err := encryptionManagerInstance.newReader(keyType,
		bucketUUID, keyID, context)
	if err != nil {
		return nil, "", fmt.Errorf(
			"encryptionManager: failed to create reader callback: %w", err)
	}
	data, err = readerCallback(data[:len(data)-4-int(keyIDLen)])
	if err != nil {
		return nil, "", fmt.Errorf(
			"encryptionManager: failed to read file with encryption: %w", err)
	}

	// remove the temp file if it exists from a previous failed re-encryption attempt,
	// to avoid leaving around stale temp files
	tempPath := path + "temp"
	if _, err := os.Stat(tempPath); err == nil {
		err = os.Remove(tempPath)
		if err != nil {
			return nil, "", fmt.Errorf(
				"encryptionManager: failed to remove existing temp file: %w", err)
		}
	}

	return data, keyID, nil
}

// re-encrypts the file at the given path with new encryption keys if the file is currently
// encrypted with any of the keys in the keysToDrop list.
func (em *encryptionManager) reencryptFile(path string, keysToDropMap map[string]struct{}) error {
	// read the file to obtain the file data and the key ID used for encryption
	data, keyID, err := em.decryptAndReadFile(path)
	if err != nil {
		return fmt.Errorf(
			"encryptionManager: failed to read file for re-encryption: %w", err)
	}

	// check if the key ID used for encryption is in the keysToDrop list
	if _, ok := keysToDropMap[keyID]; !ok {
		return nil
	}

	// create a temporary file with the same data to trigger encryption with new keys when writing,
	tempPath := path + "temp"
	_, err = em.encryptAndWriteFile(tempPath, data, 0600)
	if err != nil {
		return fmt.Errorf(
			"encryptionManager: failed to write file for re-encryption: %w", err)
	}

	// replace the original file with the temporary file that was written with new encryption keys
	err = os.Rename(tempPath, path)
	if err != nil {
		return fmt.Errorf(
			"encryptionManager: failed to replace original file with re-encrypted file: %w", err)
	}

	return nil
}

// ------------------------- rebalance implementation ---------------------------------

// withoutEmptyKeyIDs returns a copy of keys with the empty key ID sentinel
// removed. The empty key ID ("") signals that unencrypted data exists on disk
// and is intentionally tracked in the keys-in-use cache so cbauth can issue a
// dropKeys("") to trigger encryption.
func withoutEmptyKeyIDs(keys []string) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if k != "" {
			out = append(out, k)
		}
	}
	return out
}

// Suffix and directory name for encryption keys during file transfer rebalance
const keyPath = "_KEY"

// copies all relavent key deks from cbauth to a temporary location during file
// transfer rebalance.
func (em *encryptionManager) prepEncryptionKeys(primaryPath, tempPath string) error {
	_, err := os.ReadDir(primaryPath)
	if err != nil {
		return fmt.Errorf("failed to read directory at path %s: %w", primaryPath, err)
	}

	// process the primary path to obtain the key type and bucket name for which we need to prep the keys
	keyType, bucketName, _, _, err := processPath(primaryPath)
	if err != nil {
		return fmt.Errorf("failed to process path %s: %w", primaryPath, err)
	}

	// obtain the bucket UUID for the bucket name
	bucketUUID, err := em.bucketStore.getUUIDforBucket(bucketName)
	if err != nil {
		return fmt.Errorf("failed to get bucket UUID for bucket %s: %w",
			bucketName, err)
	}

	keyData := cbauth.KeyDataType{
		TypeName:   keyType,
		BucketUUID: bucketUUID,
	}

	// get the encryption keys for the bucket from cbauth. This is to obtain the latest
	// path where the keys are stored in cbauth
	keyInfo, err := cbauth.GetEncryptionKeysBlocking(context.Background(), keyData)
	if err != nil {
		return fmt.Errorf("failed to get encryption keys for bucket %s: %w",
			bucketUUID, err)
	}

	// get the keys that are currently in use for the bucket. This is needed to ensure
	// that we only copy the keys that are in use to the temporary location for rebalance
	keysInUse, err := em.getInUseKeys(keyData)
	if err != nil {
		return fmt.Errorf("failed to get keys in use for bucket %s: %w",
			bucketUUID, err)
	}

	// create a map of keys obtained from cbauth for the bucket for easy lookup when copying the keys to the temporary location
	keysMap := make(map[string]struct{})
	for _, key := range keyInfo.Keys {
		keysMap[key.Id] = struct{}{}
	}

	// ensure that all keys in use are present in the keys obtained from cbauth
	// for the bucket. Strip the empty key ID sentinel first — it signals
	// unencrypted data and is not present in cbauth's key registry.
	keysInUse = withoutEmptyKeyIDs(keysInUse)

	// if no keys present, skip creating the directory
	if len(keysInUse) == 0 {
		return nil
	}

	for _, keyId := range keysInUse {
		if _, exists := keysMap[keyId]; !exists {
			return fmt.Errorf("key with ID %s is still in use but not present in keys for bucket %s",
				keyId, bucketName)
		}
	}

	keyPath := keyInfo.Path
	destPath := tempPath

	// create the destination path for the keys in the temporary location
	err = os.MkdirAll(destPath, 0700)
	if err != nil {
		return fmt.Errorf("failed to create keys directory at path %s: %w",
			destPath, err)
	}

	// Iterate through all keys in the key path and move only those keys
	// that are in use to the destination path. This ensures that we
	// only prep the keys that are actually needed for the pindex to function.
	dirChildren, err := os.ReadDir(keyPath)
	if err != nil {
		return fmt.Errorf("failed to read keys folder at path %s: %w", keyPath, err)
	}

	// keep track of the keys that were copied to the temporary location to ensure that all keys in use are copied
	copied := make(map[string]struct{})
	for _, child := range dirChildren {
		if !child.IsDir() {
			childName := child.Name()
			parts := strings.Split(childName, ".")
			if len(parts) == 0 {
				continue
			}

			keyId := parts[0]
			if _, exists := keysMap[keyId]; exists {
				srcChildPath := filepath.Join(keyPath, childName)
				destChildPath := filepath.Join(destPath, childName+"_KEY")

				err = copyFile(srcChildPath, destChildPath)
				if err != nil {
					return fmt.Errorf("failed to copy key file from path %s "+
						"to path %s: %w", srcChildPath, destChildPath, err)
				}
				copied[keyId] = struct{}{}
			}
		}
	}

	// ensure that all keys in use were copied to the temporary location.
	for _, keyId := range keysInUse {
		if _, exists := copied[keyId]; !exists {
			return fmt.Errorf("key with ID %s is in use but was not "+
				"copied to destination path %s", keyId, destPath)
		}
	}

	return nil
}

// after pindex transfer is complete, import the keys present in the temporary
// directory to cbauth and remove the temporary directory
func (em *encryptionManager) importEncryptionKeys(path string) error {
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return fmt.Errorf("encryption: invalid path")
	}

	keysPath := filepath.Join(path, keyPath)
	if _, err := os.Stat(keysPath); os.IsNotExist(err) {
		return nil
	}

	dirChildren, err := os.ReadDir(keysPath)
	if err != nil {
		return fmt.Errorf("failed to read keys folder: %w", err)
	}

	// gather the paths of all the keys present in the temporary location to import them to cbauth
	keyPaths := make([]string, 0, len(dirChildren))
	keyIds := make([]string, 0, len(dirChildren))
	for _, child := range dirChildren {
		if !child.IsDir() {
			keyPaths = append(keyPaths, filepath.Join(keysPath, child.Name()))
			if keyId := keyIdFromKeyFileName(child.Name()); keyId != "" {
				keyIds = append(keyIds, keyId)
			}
		}
	}

	// process the path to obtain the key type and bucket name for which we need to import the keys
	keyType, bucketName, _, pindexName, err := processPath(path)
	if err != nil {
		return err
	}

	// obtain the bucket UUID for the bucket name
	bucketUUID, err := em.bucketStore.getUUIDforBucket(bucketName)
	if err != nil {
		return fmt.Errorf("failed to get bucket UUID for bucket %s: %w",
			bucketName, err)
	}

	dataType := cbauth.KeyDataType{
		TypeName:   keyType,
		BucketUUID: bucketUUID,
	}

	// report the keys in use before importing them. ns_server garbage collects
	// the keys as part of the import, before ImportEncryptionKeys returns, and
	// retires any key no service reports in use, while the copied pindex can
	// only be scanned for keys in use once opened, after the import
	// (MB-76253).
	var importedGen uint64
	if pindexName != "" && len(keyIds) > 0 {
		importedGen = em.keyStore.addImportedKeys(pindexName, keyType,
			bucketUUID, keyIds)
		log.Printf("encryptionManager: pindex %s importing keys %v for key "+
			"data %v", pindexName, keyIds, dataType)
	}

	// import the keys present in the temporary location to cbauth for the bucket.
	// This will make the keys available for use by the pindex after rebalance is complete
	err = cbauth.ImportEncryptionKeys(keyPaths, dataType, importKeyTimeout)
	if err != nil {
		// stop reporting the keys this import added, and only those
		if importedGen != 0 {
			em.keyStore.releaseImportedKeys(
				map[string]struct{}{pindexName: {}}, importedGen, importedGen)
		}
		return fmt.Errorf("failed to import encryption keys: %w", err)
	}

	// remove the keys from the temporary location after importing to cbauth to clean up
	err = os.RemoveAll(keysPath)
	if err != nil {
		return fmt.Errorf("failed to remove keys directory: %w", err)
	}

	return nil
}

// helper function to copy a file from source path to destination path.
// This is used to copy the keys from cbauth to a temporary location during
// rebalance and also to copy the keys back to cbauth after rebalance is complete
func copyFile(src string, dest string) error {
	srcFile, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("failed to open source file at path %s: %w", src, err)
	}
	defer srcFile.Close()

	destFile, err := os.Create(dest)
	if err != nil {
		return fmt.Errorf("failed to create destination file at path %s: %w", dest, err)
	}
	defer destFile.Close()

	_, err = io.Copy(destFile, srcFile)
	if err != nil {
		return fmt.Errorf("failed to copy data from path %s to path %s: %w", src, dest, err)
	}

	return nil
}
