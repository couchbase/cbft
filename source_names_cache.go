//  Copyright 2026-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package cbft

import (
	"sync"

	"github.com/couchbase/cbgt"
	log "github.com/couchbase/clog"
)

// sourceNamesCache caches the source name expansions performed on the
// authorization path of every request, which would otherwise unmarshal an index
// mapping, or walk an alias graph, per request.
//
// The two kinds of entry are keyed differently, because they stay valid for
// different lengths of time:
//
//   - A fulltext-index's source names are a function of its own definition
//     alone, so its entry is keyed on that definition's UUID and survives
//     changes to unrelated indexes.
//
//   - A fulltext-alias's source names depend on the transitive closure of its
//     targets' definitions. Editing a target changes the answer without
//     touching the alias's own UUID, so alias entries cannot be keyed on it.
//     They are scoped to a cbgt.IndexDefs revision instead, whose UUID changes
//     whenever any child definition changes, and the whole generation is
//     dropped when that revision moves on.
type sourceNamesCache struct {
	m sync.RWMutex

	// indexes holds the fulltext-index entries, keyed by index name.
	indexes map[string]*sourceNamesCacheEntry

	// aliases holds the fulltext-alias entries, keyed by index name, all of
	// them belonging to the defsUUID generation.
	defsUUID string
	aliases  map[string][]string
}

// sourceNamesValCache holds a runtime volatile cache of index definition to
// source names, for the request authorization path.
var sourceNamesValCache *sourceNamesCache

// sourceNamesCacheEntry holds the cached source names for a fulltext-index
// definition
type sourceNamesCacheEntry struct {
	indexDefUUID string
	sourceNames  []string
}

func init() {
	sourceNamesValCache = &sourceNamesCache{
		indexes: make(map[string]*sourceNamesCacheEntry),
		aliases: make(map[string][]string),
	}
}

// indexDefsUUID is the revision of a set of index definitions, and the
// generation that alias entries are scoped to. An empty string means "no
// generation to validate against", which disables the alias cache.
func indexDefsUUID(indexDefs *cbgt.IndexDefs) string {
	if indexDefs == nil {
		return ""
	}
	return indexDefs.UUID
}

// getIndexNames returns a fulltext-index's cached source names, but only if
// they were derived from the definition revision the caller holds.
func (c *sourceNamesCache) getIndexNames(indexName, indexDefUUID string) (
	[]string, bool) {
	if indexDefUUID == "" {
		// with no revision to validate against there is no way to tell a stale
		// entry from a current one, so do not serve from the cache at all
		return nil, false
	}

	c.m.RLock()
	defer c.m.RUnlock()

	entry, exists := c.indexes[indexName]
	if !exists || entry.indexDefUUID != indexDefUUID {
		return nil, false
	}

	return c.copySourceNames(entry.sourceNames), true
}

// setIndexNames caches the source names derived from a specific fulltext-index
// definition revision.
func (c *sourceNamesCache) setIndexNames(indexName, indexDefUUID string,
	sourceNames []string) {
	if indexDefUUID == "" {
		return
	}

	sourceNamesCopy := c.copySourceNames(sourceNames)

	c.m.Lock()
	c.indexes[indexName] = &sourceNamesCacheEntry{
		indexDefUUID: indexDefUUID,
		sourceNames:  sourceNamesCopy,
	}
	c.m.Unlock()
}

// getAliasNames returns a fulltext-alias's cached source names, but only if
// they were derived within the index definition generation the caller holds.
func (c *sourceNamesCache) getAliasNames(indexName, defsUUID string) (
	[]string, bool) {
	if defsUUID == "" {
		// with no generation to validate against there is no way to tell a stale
		// entry from a current one, so do not serve from the cache at all
		return nil, false
	}

	c.m.RLock()
	defer c.m.RUnlock()

	if c.defsUUID != defsUUID {
		// the definitions have moved on, so every alias expansion derived from
		// the previous generation is suspect
		return nil, false
	}
	sourceNames, exists := c.aliases[indexName]
	if !exists {
		return nil, false
	}

	return c.copySourceNames(sourceNames), true
}

// setAliasNames caches a fulltext-alias's source names against the index
// definition generation they were derived within. Entries from an older
// generation are dropped wholesale.
func (c *sourceNamesCache) setAliasNames(indexName, defsUUID string,
	sourceNames []string) {
	if defsUUID == "" {
		return
	}

	stored := c.copySourceNames(sourceNames)

	c.m.Lock()
	if c.defsUUID != defsUUID {
		c.defsUUID = defsUUID
		c.aliases = make(map[string][]string)
	}
	c.aliases[indexName] = stored
	c.m.Unlock()
}

// reset drops any entries for an index
func (c *sourceNamesCache) reset(indexName string) {
	c.m.Lock()
	delete(c.indexes, indexName)
	delete(c.aliases, indexName)
	c.m.Unlock()
}

// prune drops index entries for indexes absent from the given definitions. Like
// reset this is only about not retaining memory for deleted indexes.
func (c *sourceNamesCache) prune(indexDefs *cbgt.IndexDefs) {
	if indexDefs == nil {
		return
	}

	c.m.Lock()
	for indexName := range c.indexes {
		if _, live := indexDefs.IndexDefs[indexName]; !live {
			delete(c.indexes, indexName)
		}
	}
	c.m.Unlock()
}

// Make a copy of the source names slice, so that callers may retain or modify it
// freely.
func (c *sourceNamesCache) copySourceNames(names []string) []string {
	rv := make([]string, len(names))
	copy(rv, names)
	return rv
}

// refreshSourceNamesCache precomputes the source names for every index in the
// given definitions, so that the authorization path finds them already cached
// instead of unmarshalling an index mapping while serving a request.
func refreshSourceNamesCache(indexDefs *cbgt.IndexDefs) {
	if indexDefs == nil || sourceNamesValCache == nil {
		return
	}

	sourceNamesValCache.prune(indexDefs)

	// Expand the aliases only after every plain index, so that each alias walk
	// finds its targets already cached.
	var aliases []*cbgt.IndexDef
	for _, indexDef := range indexDefs.IndexDefs {
		switch indexDef.Type {
		case "fulltext-alias":
			aliases = append(aliases, indexDef)
		case "fulltext-index":
			if _, err := getSourceNamesFromIndexDef(indexDef); err != nil {
				log.Warnf("source_names_cache: refresh, indexName: %v, err: %v",
					indexDef.Name, err)
			}
		}
	}

	for _, indexDef := range aliases {
		if _, err := getSourceNamesFromAlias(indexDef.Name, indexDefs.IndexDefs, indexDefs.UUID); err != nil {
			log.Warnf("source_names_cache: refresh alias, indexName: %v, err: %v",
				indexDef.Name, err)
		}
	}
}
