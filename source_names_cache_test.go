//  Copyright 2026-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package cbft

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/couchbase/cbgt"
)

// A single-collection scope.collection index.
const singleCollParams = `{"mapping": {"default_mapping": {"dynamic": true,
	"enabled": false}, "types": {"scope1.collection1.brewery": {"enabled": true,
	"dynamic": false}}}, "doc_config": {"mode": "scope.collection.type_field",
	"type_field": "type"}}`

const twoCollParams = `{"mapping": {"default_mapping": {"dynamic": true,
	"enabled": false}, "types": {"scope1.collection1.brewery": {"enabled": true,
	"dynamic": false}, "scope1.collection2.beer": {"enabled": true,
	"dynamic": false}}}, "doc_config": {"mode": "scope.collection.type_field",
	"type_field": "type"}}`

// One indexed collection plus a synonym collection. The synonym collection is
// read by the index too, so it has to show up in the source names.
const synonymCollParams = `{"mapping": {"default_mapping": {"dynamic": true,
	"enabled": false}, "types": {"scope1.collection1.brewery": {"enabled": true,
	"dynamic": false}}, "analysis": {"synonym_sources": {"syn1": {
	"collection": "syncoll", "analyzer": "standard"}}}}, "doc_config": {
	"mode": "scope.collection.type_field", "type_field": "type"}}`

// resetSourceNameCaches puts the package-level caches back into a known empty
// state, since these tests assert on their contents.
func resetSourceNameCaches() {
	metaFieldValCache = &collMetaFieldCache{
		cache:            make(map[string]string),
		sourceDetailsMap: make(map[string]*sourceDetails),
	}
	sourceNamesValCache = &sourceNamesCache{
		indexes: make(map[string]*sourceNamesCacheEntry),
		aliases: make(map[string][]string),
	}
}

func sortedSourceNames(t *testing.T, indexDef *cbgt.IndexDef) []string {
	t.Helper()
	rv, err := getSourceNamesFromIndexDef(indexDef)
	if err != nil {
		t.Fatalf("getSourceNamesFromIndexDef: %v", err)
	}
	sort.Strings(rv)
	return rv
}

// -----------------------------------------------------------------------------
// fulltext-index entries, keyed on the definition's own revision

// TestSourceNamesCacheHit proves the second call is served from the cache, by
// corrupting Params afterwards while leaving the UUID alone. A recompute would
// fail or return something different; the cache must still answer.
func TestSourceNamesCacheHit(t *testing.T) {
	resetSourceNameCaches()

	def := &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-1",
		SourceName: "bucket1", Params: singleCollParams,
	}

	want := sortedSourceNames(t, def)
	if len(want) == 0 {
		t.Fatal("expected at least one source name")
	}

	// same revision, unusable params: only the cache can answer this
	poisoned := *def
	poisoned.Params = `{"mapping": not json at all`
	if got := sortedSourceNames(t, &poisoned); !reflect.DeepEqual(got, want) {
		t.Fatalf("cache miss on an unchanged revision: got %v, want %v", got, want)
	}
}

// TestSourceNamesCacheInvalidatedByUUID is the core invalidation contract: a
// changed definition carries a new UUID, so the old entry must not be served.
func TestSourceNamesCacheInvalidatedByUUID(t *testing.T) {
	resetSourceNameCaches()

	def := &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-1",
		SourceName: "bucket1", Params: singleCollParams,
	}
	first := sortedSourceNames(t, def)

	// the index is updated to cover a second collection; cbgt assigns a new UUID
	updated := &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-2",
		SourceName: "bucket1", Params: twoCollParams,
	}
	second := sortedSourceNames(t, updated)

	if reflect.DeepEqual(first, second) {
		t.Fatalf("expected the updated definition to yield different names, "+
			"both gave %v", first)
	}
	if len(second) != 2 {
		t.Fatalf("expected 2 source names after the update, got %v", second)
	}

	// and the new value must now be the cached one
	poisoned := *updated
	poisoned.Params = `{"mapping": not json at all`
	if got := sortedSourceNames(t, &poisoned); !reflect.DeepEqual(got, second) {
		t.Fatalf("updated names were not cached: got %v, want %v", got, second)
	}
}

// TestSourceNamesCacheSourceNameChange covers a definition change that alters
// the answer without touching the mapping at all.
func TestSourceNamesCacheSourceNameChange(t *testing.T) {
	resetSourceNameCaches()

	before := sortedSourceNames(t, &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-1",
		SourceName: "bucketA", Params: singleCollParams,
	})
	after := sortedSourceNames(t, &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-2",
		SourceName: "bucketB", Params: singleCollParams,
	})

	if reflect.DeepEqual(before, after) {
		t.Fatalf("source rename produced identical names: %v", before)
	}
	for _, n := range after {
		if len(n) < 7 || n[:7] != "bucketB" {
			t.Fatalf("stale bucket in %v", after)
		}
	}
}

// TestSourceNamesCacheRecreatedIndex covers delete-then-recreate under the same
// name, which is the case a name-keyed cache would get wrong without the UUID.
func TestSourceNamesCacheRecreatedIndex(t *testing.T) {
	resetSourceNameCaches()

	first := sortedSourceNames(t, &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-1",
		SourceName: "bucket1", Params: twoCollParams,
	})
	if len(first) != 2 {
		t.Fatalf("expected 2 names, got %v", first)
	}

	// dropped and recreated over one collection, same name, fresh UUID
	second := sortedSourceNames(t, &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-2",
		SourceName: "bucket1", Params: singleCollParams,
	})
	if len(second) != 1 {
		t.Fatalf("expected 1 name after recreation, got %v", second)
	}
}

// TestSourceNamesCacheSkippedWithoutUUID pins the safety valve: with no
// revision to validate against, nothing may be served from the cache.
func TestSourceNamesCacheSkippedWithoutUUID(t *testing.T) {
	resetSourceNameCaches()

	one := sortedSourceNames(t, &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", SourceName: "bucket1",
		Params: twoCollParams,
	})
	if len(one) != 2 {
		t.Fatalf("expected 2 names, got %v", one)
	}

	// a different definition under the same (empty) UUID must not be served the
	// previous answer
	two := sortedSourceNames(t, &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", SourceName: "bucket1",
		Params: singleCollParams,
	})
	if len(two) != 1 {
		t.Fatalf("empty UUID served a stale entry: got %v", two)
	}

	if len(sourceNamesValCache.indexes) != 0 {
		t.Fatalf("expected nothing cached without a UUID, got %v",
			sourceNamesValCache.indexes)
	}
}

// TestSourceNamesCacheErrorsNotCached matters because the uncached path can
// fail transiently; a cached failure would be permanent.
func TestSourceNamesCacheErrorsNotCached(t *testing.T) {
	resetSourceNameCaches()

	broken := &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-1",
		SourceName: "bucket1",
		// scope.collection mode, but no mapping to parse
		Params: `{"doc_config": {"mode": "scope.collection.type_field"}}`,
	}
	if _, err := getSourceNamesFromIndexDef(broken); err == nil {
		t.Fatal("expected an error for a definition with no mapping")
	}
	if len(sourceNamesValCache.indexes) != 0 {
		t.Fatalf("a failure was cached: %v", sourceNamesValCache.indexes)
	}

	// the same revision must succeed once it becomes computable
	fixed := *broken
	fixed.Params = singleCollParams
	if got := sortedSourceNames(t, &fixed); len(got) != 1 {
		t.Fatalf("expected 1 name after the definition became parseable, got %v", got)
	}
}

// TestSourceNamesCacheResetEvicts covers OnDeleteIndex, which resets this
// alongside the rest of the per-index caches.
func TestSourceNamesCacheResetEvicts(t *testing.T) {
	resetSourceNameCaches()

	def := &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-1",
		SourceName: "bucket1", Params: singleCollParams,
	}
	sortedSourceNames(t, def)
	if len(sourceNamesValCache.indexes) != 1 {
		t.Fatalf("expected one cached entry, got %v", sourceNamesValCache.indexes)
	}

	sourceNamesValCache.reset("idx")
	if len(sourceNamesValCache.indexes) != 0 {
		t.Fatalf("reset did not evict: %v", sourceNamesValCache.indexes)
	}
}

// TestSourceNamesCachePrune covers the reconcile path: deleted indexes must not
// retain entries, live ones must keep theirs.
func TestSourceNamesCachePrune(t *testing.T) {
	resetSourceNameCaches()

	for _, name := range []string{"keep", "drop"} {
		sortedSourceNames(t, &cbgt.IndexDef{
			Type: "fulltext-index", Name: name, UUID: "rev-1",
			SourceName: "bucket1", Params: singleCollParams,
		})
	}
	if len(sourceNamesValCache.indexes) != 2 {
		t.Fatalf("expected 2 cached entries, got %d", len(sourceNamesValCache.indexes))
	}

	sourceNamesValCache.prune(&cbgt.IndexDefs{
		IndexDefs: map[string]*cbgt.IndexDef{"keep": {Name: "keep"}},
	})

	if _, ok := sourceNamesValCache.indexes["keep"]; !ok {
		t.Fatal("prune dropped a live index")
	}
	if _, ok := sourceNamesValCache.indexes["drop"]; ok {
		t.Fatal("prune kept a deleted index")
	}

	// a nil IndexDefs must be a no-op rather than wiping everything
	sourceNamesValCache.prune(nil)
	if len(sourceNamesValCache.indexes) != 1 {
		t.Fatalf("nil prune changed the cache: %v", sourceNamesValCache.indexes)
	}
}

// TestSourceNamesCacheCopyIn covers the copy setIndexNames makes on the way
// in: the slice handed to it comes from the compute path and is also returned to
// the caller, so storing it directly would let that caller corrupt the cache.
func TestSourceNamesCacheCopyIn(t *testing.T) {
	resetSourceNameCaches()

	def := &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-1",
		SourceName: "bucket1", Params: twoCollParams,
	}

	// this call misses, so it returns the freshly computed slice
	fromMiss := sortedSourceNames(t, def)
	want := append([]string(nil), fromMiss...)
	for i := range fromMiss {
		fromMiss[i] = "corrupted"
	}

	if got := sortedSourceNames(t, def); !reflect.DeepEqual(got, want) {
		t.Fatalf("cache corrupted via the slice returned on a miss: got %v, want %v",
			got, want)
	}
}

// TestSourceNamesCacheCopyOut covers the copy getIndexNames makes on the way
// out. This needs a slice obtained from a cache *hit*: the one returned on a
// miss is the compute path's own slice, which copyIn already protects against,
// so corrupting that would pass even with the copy-out removed.
func TestSourceNamesCacheCopyOut(t *testing.T) {
	resetSourceNameCaches()

	def := &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-1",
		SourceName: "bucket1", Params: twoCollParams,
	}
	sortedSourceNames(t, def) // populate

	fromHit := sortedSourceNames(t, def)
	want := append([]string(nil), fromHit...)
	for i := range fromHit {
		fromHit[i] = "corrupted"
	}

	if got := sortedSourceNames(t, def); !reflect.DeepEqual(got, want) {
		t.Fatalf("cache corrupted via the slice returned on a hit: got %v, want %v",
			got, want)
	}
}

// TestSourceNamesCacheConcurrent is meaningful under -race.
func TestSourceNamesCacheConcurrent(t *testing.T) {
	resetSourceNameCaches()

	defs := []*cbgt.IndexDef{
		{Type: "fulltext-index", Name: "a", UUID: "rev-1", SourceName: "b1", Params: singleCollParams},
		{Type: "fulltext-index", Name: "b", UUID: "rev-1", SourceName: "b2", Params: twoCollParams},
		{Type: "fulltext-index", Name: "a", UUID: "rev-2", SourceName: "b1", Params: twoCollParams},
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			def := defs[i%len(defs)]
			for j := 0; j < 20; j++ {
				if _, err := getSourceNamesFromIndexDef(def); err != nil {
					t.Errorf("concurrent lookup failed: %v", err)
					return
				}
				if j%7 == 0 {
					sourceNamesValCache.reset(def.Name)
				}
			}
		}(i)
	}
	wg.Wait()
}

// -----------------------------------------------------------------------------
// the source names depend on the definition alone

// TestSourceNamesSynonymCollections checks that synonym collections, which the
// index reads as well, are part of the source names.
func TestSourceNamesSynonymCollections(t *testing.T) {
	resetSourceNameCaches()

	def := &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-1",
		SourceName: "bucket1", Params: synonymCollParams,
	}

	got := sortedSourceNames(t, def)
	want := []string{"bucket1:scope1:collection1", "bucket1:scope1:syncoll"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

// TestSourceNamesIgnoreStaleMetaFieldValCache: metaFieldValCache is keyed by
// index name and refreshed separately from the definitions, so after an edit it
// can still hold the previous revision's collections, or mid refresh only some
// of them. The source names are cached against the definition's UUID, so they
// must come from that definition alone: had they been read from
// metaFieldValCache, the stale answer would have been cached against the new
// UUID and served until the next edit, under-demanding permissions for any
// collection the edit added.
func TestSourceNamesIgnoreStaleMetaFieldValCache(t *testing.T) {
	resetSourceNameCaches()

	// metaFieldValCache still describes the previous revision, which only
	// indexed collection1 (with a stale extra collection for good measure)
	metaFieldValCache.setValue("idx", "scope1", 8, "collection1", 9, true)
	metaFieldValCache.setValue("idx", "scope1", 8, "oldcoll", 11, true)

	// the current revision indexes collection1 and collection2
	def := &cbgt.IndexDef{
		Type: "fulltext-index", Name: "idx", UUID: "rev-2",
		SourceName: "bucket1", Params: twoCollParams,
	}
	want := []string{"bucket1:scope1:collection1", "bucket1:scope1:collection2"}

	if got := sortedSourceNames(t, def); !reflect.DeepEqual(got, want) {
		t.Fatalf("expected %v from the definition, got %v", want, got)
	}

	// and that is what was cached against the revision
	cached, ok := sourceNamesValCache.getIndexNames("idx", "rev-2")
	if !ok {
		t.Fatal("expected the source names to be cached against rev-2")
	}
	sort.Strings(cached)
	if !reflect.DeepEqual(cached, want) {
		t.Fatalf("expected %v cached against rev-2, got %v", want, cached)
	}
}

// -----------------------------------------------------------------------------
// fulltext-alias entries

func aliasDef(name string, targets ...string) *cbgt.IndexDef {
	params := `{"targets": {`
	for i, target := range targets {
		if i > 0 {
			params += ","
		}
		params += `"` + target + `": {}`
	}
	params += `}}`

	return &cbgt.IndexDef{Type: "fulltext-alias", Name: name,
		UUID: name + "-rev-1", Params: params}
}

// TestAliasSourceNamesCachedWithinGeneration proves the alias walk is served
// from the cache while the index definitions are unchanged.
func TestAliasSourceNamesCachedWithinGeneration(t *testing.T) {
	resetSourceNameCaches()

	byName := map[string]*cbgt.IndexDef{
		"al": aliasDef("al", "idx"),
		"idx": {Type: "fulltext-index", Name: "idx", UUID: "rev-1",
			SourceName: "bucket1", Params: twoCollParams},
	}

	first, err := getSourceNamesFromAlias("al", byName, "defs-1")
	if err != nil {
		t.Fatalf("getSourceNamesFromAlias: %v", err)
	}
	if len(first) != 2 {
		t.Fatalf("expected 2 source names, got %v", first)
	}

	// the alias params become unparseable, but the generation has not moved:
	// only the cache can answer this
	byName["al"].Params = `{"targets": not json at all`
	second, err := getSourceNamesFromAlias("al", byName, "defs-1")
	if err != nil {
		t.Fatalf("expected a cache hit, got err: %v", err)
	}
	sort.Strings(first)
	sort.Strings(second)
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("alias cache miss within one generation: got %v, want %v",
			second, first)
	}
}

// TestAliasSourceNamesNotCachedWithoutGeneration pins the safety valve for a
// walk over definitions that are not a cfg revision -- findCouchbaseSourceNames
// expanding a proposed definition, for instance.
func TestAliasSourceNamesNotCachedWithoutGeneration(t *testing.T) {
	resetSourceNameCaches()

	byName := map[string]*cbgt.IndexDef{
		"al": aliasDef("al", "idx"),
		"idx": {Type: "fulltext-index", Name: "idx", UUID: "rev-1",
			SourceName: "bucket1", Params: twoCollParams},
	}

	if _, err := getSourceNamesFromAlias("al", byName, ""); err != nil {
		t.Fatalf("getSourceNamesFromAlias: %v", err)
	}
	if len(sourceNamesValCache.aliases) != 0 {
		t.Fatalf("expected nothing cached without a generation, got %v",
			sourceNamesValCache.aliases)
	}
}

// TestAliasSourceNamesInvalidatedByTargetEdit is why alias entries are scoped
// to a definitions revision rather than keyed on the alias's own UUID: an
// alias's answer is the transitive closure of its *targets'* definitions, so
// editing a target changes it while leaving the alias definition, and so the
// alias's own UUID, untouched.
func TestAliasSourceNamesInvalidatedByTargetEdit(t *testing.T) {
	resetSourceNameCaches()

	al := aliasDef("al", "idx")

	before, err := getSourceNamesFromAlias("al", map[string]*cbgt.IndexDef{
		"al": al,
		"idx": {Type: "fulltext-index", Name: "idx", UUID: "rev-1",
			SourceName: "bucket1", Params: singleCollParams},
	}, "defs-1")
	if err != nil {
		t.Fatalf("getSourceNamesFromAlias: %v", err)
	}
	if len(before) != 1 {
		t.Fatalf("expected 1 source name, got %v", before)
	}

	// the target grows a second collection. Its UUID changes and so does the
	// definitions revision, but note that `al` is the very same definition at
	// the very same revision.
	after, err := getSourceNamesFromAlias("al", map[string]*cbgt.IndexDef{
		"al": al,
		"idx": {Type: "fulltext-index", Name: "idx", UUID: "rev-2",
			SourceName: "bucket1", Params: twoCollParams},
	}, "defs-2")
	if err != nil {
		t.Fatalf("getSourceNamesFromAlias: %v", err)
	}
	if len(after) != 2 {
		t.Fatalf("a target edit was not picked up, still got %v", after)
	}
}

// TestAliasCacheHoldsEveryAliasOfAGeneration covers the shared generation
// field: writing an entry under a different generation drops the whole map, so
// two aliases of the *same* generation must both survive.
func TestAliasCacheHoldsEveryAliasOfAGeneration(t *testing.T) {
	resetSourceNameCaches()

	byName := map[string]*cbgt.IndexDef{
		"alA": aliasDef("alA", "idx"),
		"alB": aliasDef("alB", "idx"),
		"idx": {Type: "fulltext-index", Name: "idx", UUID: "rev-1",
			SourceName: "bucket1", Params: twoCollParams},
	}

	for _, name := range []string{"alA", "alB"} {
		if _, err := getSourceNamesFromAlias(name, byName, "defs-1"); err != nil {
			t.Fatalf("getSourceNamesFromAlias(%s): %v", name, err)
		}
	}

	if len(sourceNamesValCache.aliases) != 2 {
		t.Fatalf("expected both aliases cached, got %v -- caching the second "+
			"evicted the first", sourceNamesValCache.aliases)
	}

	// and a new generation drops them both
	if _, err := getSourceNamesFromAlias("alA", byName, "defs-2"); err != nil {
		t.Fatalf("getSourceNamesFromAlias: %v", err)
	}
	if _, stale := sourceNamesValCache.aliases["alB"]; stale {
		t.Fatal("an entry from the previous generation survived")
	}
}

// TestAliasNestedExpansionNotCached covers a diamond: two aliases that both
// target a third. The outer walk skips the shared alias the second time it
// reaches it, so that nested result is a subset -- caching it would serve a
// short list to a later request for that alias on its own. The recursion runs
// through computeSourceNamesForAlias, which never touches the cache.
func TestAliasNestedExpansionNotCached(t *testing.T) {
	resetSourceNameCaches()

	byName := map[string]*cbgt.IndexDef{
		"top":    aliasDef("top", "left", "right"),
		"left":   aliasDef("left", "shared"),
		"right":  aliasDef("right", "shared"),
		"shared": aliasDef("shared", "idx"),
		"idx": {Type: "fulltext-index", Name: "idx", UUID: "rev-1",
			SourceName: "bucket1", Params: twoCollParams},
	}

	if _, err := getSourceNamesFromAlias("top", byName, "defs-1"); err != nil {
		t.Fatalf("getSourceNamesFromAlias(top): %v", err)
	}

	// whichever of left/right the outer walk visited second saw `shared`
	// already on the path and skipped it, so both must still expand fully on
	// their own
	for _, name := range []string{"left", "right", "shared"} {
		got, err := getSourceNamesFromAlias(name, byName, "defs-1")
		if err != nil {
			t.Fatalf("getSourceNamesFromAlias(%s): %v", name, err)
		}
		if len(got) != 2 {
			t.Fatalf("%s expanded to %v; a partial nested result was cached",
				name, got)
		}
	}
}

// -----------------------------------------------------------------------------
// permission expansion

type stubRequestParser struct {
	indexName   string
	indexDef    *cbgt.IndexDef
	req         *http.Request
	requestType string
	collections []string
}

func (s *stubRequestParser) GetIndexName() (string, error) { return s.indexName, nil }

func (s *stubRequestParser) GetPIndexName() (string, error) {
	return "", fmt.Errorf("stub: no pindex name")
}

func (s *stubRequestParser) GetIndexDef() (*cbgt.IndexDef, error) {
	return s.indexDef, nil
}

func (s *stubRequestParser) GetRequest() (interface{}, string) {
	return s.req, s.requestType
}

func (s *stubRequestParser) GetCollectionNames() ([]string, error) {
	return s.collections, nil
}

func (s *stubRequestParser) GetBucketName() (string, error) {
	return "", fmt.Errorf("stub: no bucket name")
}

const sourcePermTemplate = "cluster.collection[<sourceName>].fts!write"

// TestExpandPermEmptyForUnresolvableSource pins what a source decorated
// template does when it expands to no source names at all -- an alias whose
// targets have all been deleted, here.
//
// NOTE the consequence: checkAPIAuth and the gRPC authenticator both read an
// empty permission list as "no permission required" and serve the request, so
// this path runs with no authorization check. A zero target alias reaching
// findCouchbaseSourceNames on a PUT does the same. This test records the
// behaviour rather than endorsing it.
func TestExpandPermEmptyForUnresolvableSource(t *testing.T) {
	resetSourceNameCaches()

	defs := &cbgt.IndexDefs{
		UUID: "defs-1",
		IndexDefs: map[string]*cbgt.IndexDef{
			"orphaned": aliasDef("orphaned", "deleted-target"),
		},
	}

	perms, err := expandPerm(&stubDefinitionLookuper{defs: defs},
		&stubRequestParser{indexName: "orphaned"},
		sourcePermTemplate, "POST", "/api/index/{indexName}/query")
	if err != nil {
		t.Fatalf("expandPerm: %v", err)
	}

	if len(perms) != 0 {
		t.Fatalf("expected no permissions for an unresolvable source, got %v",
			perms)
	}
}

// TestStaticPermForPath pins the split that lets checkAPIAuth authenticate
// before it parses anything: the genuinely public paths have to stay public.
func TestStaticPermForPath(t *testing.T) {
	tests := []struct {
		method       string
		path         string
		wantPerm     string
		wantRequired bool
	}{
		{"GET", "/api/ping", "", false},
		{"GET", "/api/index", "", false}, // "{}" -- the handler filters itself
		{"PUT", "/api/index/{indexName}", sourcePermTemplate, true},
		{"GET", "/api/cfg", "cluster.settings.fts!read", true},
		{"GET", "/no/such/path", restPermDefault, true},
	}

	for _, test := range tests {
		perm, required := staticPermForPath(test.method, test.path)
		if required != test.wantRequired {
			t.Errorf("%s %s: authRequired %v, want %v",
				test.method, test.path, required, test.wantRequired)
		}
		if required && perm != test.wantPerm {
			t.Errorf("%s %s: perm %q, want %q",
				test.method, test.path, perm, test.wantPerm)
		}
	}
}

// -----------------------------------------------------------------------------
// request supplied definitions must stay out of the cache

// TestRequestSuppliedIndexDefNotCached covers the cache poisoning shape: a PUT
// to an unused index name, whose body claims to be a real index at its current
// revision but covers fewer collections. Caching that would key an
// attacker-chosen expansion to the real index's revision, and it would then be
// served to every later query on that index -- from a code path that runs
// before the caller has been authorized for anything.
func TestRequestSuppliedIndexDefNotCached(t *testing.T) {
	resetSourceNameCaches()

	victim := &cbgt.IndexDef{
		Type: "fulltext-index", Name: "victim", UUID: "victim-rev-1",
		SourceName: "bucket1", Params: twoCollParams,
	}
	defs := &cbgt.IndexDefs{
		UUID:      "defs-1",
		IndexDefs: map[string]*cbgt.IndexDef{"victim": victim},
	}

	rp := &stubRequestParser{
		indexName:   "unused-name",
		requestType: "REST",
		req:         httptest.NewRequest("PUT", "/api/index/unused-name", nil),
		indexDef: &cbgt.IndexDef{
			Type: "fulltext-index", Name: "victim", UUID: "victim-rev-1",
			SourceType: cbgt.SOURCE_GOCBCORE, SourceName: "bucket1",
			Params: singleCollParams,
		},
	}

	if _, err := sourceNamesFromReq(&stubDefinitionLookuper{defs: defs}, rp,
		"PUT", "/api/index/{indexName}"); err != nil {
		t.Fatalf("sourceNamesFromReq: %v", err)
	}

	if entry, exists := sourceNamesValCache.indexes["victim"]; exists {
		t.Fatalf("a request supplied definition was cached against a real "+
			"index's revision: %v", entry)
	}

	// and the real index still expands to its own, wider set
	if got := sortedSourceNames(t, victim); len(got) != 2 {
		t.Fatalf("the victim's expansion was narrowed to %v", got)
	}
}

// TestRequestSuppliedAliasDefNotCached is the alias counterpart of the above.
// findCouchbaseSourceNames expands a proposed definition that came from the
// request body, over a definition map that is the cfg's plus that proposal --
// which is not a cfg revision. Nothing derived from it may reach the cache, and
// in particular it must not disturb entries already cached for real aliases.
func TestRequestSuppliedAliasDefNotCached(t *testing.T) {
	resetSourceNameCaches()

	real := aliasDef("real-alias", "idx")
	defs := &cbgt.IndexDefs{
		UUID: "defs-1",
		IndexDefs: map[string]*cbgt.IndexDef{
			"real-alias": real,
			"idx": {Type: "fulltext-index", Name: "idx", UUID: "rev-1",
				SourceName: "bucket1", Params: twoCollParams},
		},
	}

	// a real alias is cached first
	if _, err := getSourceNamesFromAlias("real-alias", defs.IndexDefs,
		defs.UUID); err != nil {
		t.Fatalf("getSourceNamesFromAlias: %v", err)
	}
	if _, ok := sourceNamesValCache.aliases["real-alias"]; !ok {
		t.Fatal("the real alias was not cached")
	}

	// now a PUT to an unused name, carrying a proposed alias definition
	rp := &stubRequestParser{
		indexName:   "unused-name",
		requestType: "REST",
		req:         httptest.NewRequest("PUT", "/api/index/unused-name", nil),
		indexDef:    aliasDef("unused-name", "idx"),
	}

	if _, err := sourceNamesFromReq(&stubDefinitionLookuper{defs: defs}, rp,
		"PUT", "/api/index/{indexName}"); err != nil {
		t.Fatalf("sourceNamesFromReq: %v", err)
	}

	if entry, exists := sourceNamesValCache.aliases["unused-name"]; exists {
		t.Errorf("a request supplied alias definition was cached: %v", entry)
	}
	if _, ok := sourceNamesValCache.aliases["real-alias"]; !ok {
		t.Error("a request supplied alias definition evicted a real alias's " +
			"cached entry")
	}
}
