//  Copyright 2020-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package cbft

import (
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/blevesearch/bleve/v2/mapping"
)

func buildMapping(mappings []string, defaultMapping bool) *mapping.IndexMappingImpl {
	im := mapping.NewIndexMapping()
	for _, m := range mappings {
		childMapping := mapping.NewDocumentMapping()
		im.AddDocumentMapping(m, childMapping)
	}
	im.DefaultMapping.Enabled = defaultMapping
	return im
}

func TestScopeCollectionTypeMappings(t *testing.T) {
	tests := []struct {
		title          string
		skipMapping    bool
		defaultMapping bool
		im             *mapping.IndexMappingImpl
		scope          string
		colls          []string
		tmappings      []string
	}{
		{
			title:          "simple collection index mapping",
			skipMapping:    false,
			defaultMapping: false,
			im:             buildMapping([]string{"scope1.collection1.beer"}, false),
			scope:          "scope1",
			colls:          []string{"collection1"},
			tmappings:      []string{"beer"},
		},
		{
			title:          "single collection, multiple type mapping",
			skipMapping:    false,
			defaultMapping: false,
			im:             buildMapping([]string{"scope1.collection1.beer", "scope1.collection1.brewery"}, false),
			scope:          "scope1",
			colls:          []string{"collection1", "collection1"},
			tmappings:      []string{"beer", "brewery"},
		},
		{
			title:          "multi collection, index type mappings",
			skipMapping:    false,
			defaultMapping: false,
			im:             buildMapping([]string{"scope1.collection1.beer", "scope1.collection2.airport"}, false),
			scope:          "scope1",
			colls:          []string{"collection1", "collection2"},
			tmappings:      []string{"airport", "beer"},
		},
		{
			title:          "single collection, single type mapping, skipmapping",
			skipMapping:    true,
			defaultMapping: false,
			im:             buildMapping([]string{"scope1.collection1.beer", "scope1.collection1.airport"}, false),
			scope:          "scope1",
			colls:          []string{"collection1"},
			tmappings:      nil,
		},
		{
			title:          "single collection, multiple type mapping, skipmapping",
			skipMapping:    true,
			defaultMapping: false,
			im:             buildMapping([]string{"scope1.collection1.beer", "scope1.collection2.airport"}, false),
			scope:          "scope1",
			colls:          []string{"collection1", "collection2"},
			tmappings:      nil,
		},
		{
			title:          "multi collection, multi type mappings",
			skipMapping:    true,
			defaultMapping: false,
			im:             buildMapping([]string{"scope1.collection1.beer", "scope1.collection2.airport"}, false),
			scope:          "scope1",
			colls:          []string{"collection1", "collection2"},
			tmappings:      nil,
		},
		{
			title:          "multi scope mappings",
			skipMapping:    false,
			defaultMapping: true,
			im:             buildMapping([]string{"scope1.collection1.beer"}, true),
			scope:          "",
			colls:          nil,
			tmappings:      nil,
		},
		{
			title:          "normal type mappings",
			skipMapping:    false,
			defaultMapping: false,
			im:             buildMapping([]string{"beer", "brewery"}, false),
			scope:          "_default",
			colls:          []string{"_default", "_default"},
			tmappings:      []string{"beer", "brewery"},
		},
		{
			title:          "normal type mappings with skip",
			skipMapping:    true,
			defaultMapping: false,
			im:             buildMapping([]string{"beer", "brewery"}, false),
			scope:          "_default",
			colls:          []string{"_default"},
			tmappings:      nil,
		},
	}

	for _, test := range tests {
		scope, colls, tmappings, err := getScopeCollTypeMappings(test.im, test.skipMapping, nil)
		if err != nil && !test.defaultMapping {
			t.Errorf("test %s failed, err: %v", test.title, err)
		}
		if scope != test.scope {
			t.Errorf("expected scope '%s' got '%s' for '%s'", test.scope, scope, test.title)
		}
		sort.Strings(colls)
		sort.Strings(test.colls)
		if !reflect.DeepEqual(colls, test.colls) {
			t.Errorf("expected collections '%v' got '%v' for '%s'", test.colls, colls, test.title)
		}
		sort.Strings(tmappings)
		sort.Strings(test.tmappings)
		if !reflect.DeepEqual(tmappings, test.tmappings) {
			t.Errorf("expected type mappings '%v' got '%v' for '%s'", test.tmappings, tmappings, test.title)
		}
	}
}

func TestScopeCollectionTypeMappingsErrorCases(t *testing.T) {
	tests := []struct {
		title       string
		skipMapping bool
		im          *mapping.IndexMappingImpl
		errText     string
	}{
		{
			title:       "simple collection index mapping with default mapping enabled",
			skipMapping: false,
			im:          buildMapping([]string{"scope1.collection1.beer"}, true),
			errText:     "collection_utils: multiple scopes found",
		},
		{
			title:       "multiple scope in type mappings",
			skipMapping: true,
			im:          buildMapping([]string{"scope1.collection1.beer", "scope2.collection1.brewery"}, true),
			errText:     "collection_utils: multiple scopes found",
		},
	}

	for _, test := range tests {
		_, _, _, err := getScopeCollTypeMappings(test.im, test.skipMapping, nil)
		if err == nil || !strings.HasPrefix(err.Error(), test.errText) {
			t.Errorf("err %v expected, but test %s passed", test.errText, test.title)
		}
	}
}

func TestVectorTypeMappingFilter(t *testing.T) {
	vecField := func(typ string) *mapping.FieldMapping {
		fm := mapping.NewTextFieldMapping()
		fm.Type = typ
		return fm
	}
	docWith := func(name string, child *mapping.DocumentMapping) *mapping.DocumentMapping {
		dm := mapping.NewDocumentStaticMapping()
		dm.AddSubDocumentMapping(name, child)
		return dm
	}
	leaf := func(typ string) *mapping.DocumentMapping {
		dm := mapping.NewDocumentStaticMapping()
		dm.AddFieldMapping(vecField(typ))
		return dm
	}
	disabled := func(dm *mapping.DocumentMapping) *mapping.DocumentMapping {
		dm.Enabled = false
		return dm
	}

	tests := []struct {
		title   string
		dm      *mapping.DocumentMapping
		exclude bool
	}{
		{"nil mapping", nil, true},
		{"no fields", mapping.NewDocumentStaticMapping(), true},
		{"top-level text field", docWith("name", leaf("text")), true},
		{"top-level vector", docWith("embedding", leaf("vector")), false},
		{"top-level vector_base64", docWith("embedding", leaf("vector_base64")), false},
		// MB-76285: vector inside a JSON object must qualify for training
		{"vector one level down",
			docWith("product", docWith("embedding", leaf("vector"))), false},
		{"vector_base64 two levels down",
			docWith("a", docWith("b", docWith("emb", leaf("vector_base64")))), false},
		{"nested text only",
			docWith("product", docWith("name", leaf("text"))), true},
		{"disabled type mapping",
			disabled(docWith("embedding", leaf("vector"))), true},
		{"vector under disabled child",
			docWith("product", disabled(docWith("embedding", leaf("vector")))), true},
		{"disabled vector leaf",
			docWith("product", docWith("embedding", disabled(leaf("vector")))), true},
	}

	for _, test := range tests {
		if got := vectorTypeMappingFilter(test.dm); got != test.exclude {
			t.Errorf("%s: expected exclude=%v, got %v", test.title, test.exclude, got)
		}
	}

	// end to end: a collection whose only vector is nested must be returned
	im := mapping.NewIndexMapping()
	im.DefaultMapping.Enabled = false
	im.AddDocumentMapping("lab.items",
		docWith("product", docWith("embedding", leaf("vector"))))
	im.AddDocumentMapping("lab.other", docWith("name", leaf("text")))
	scope, colls, _, err := getScopeCollTypeMappings(im, false, vectorTypeMappingFilter)
	if err != nil {
		t.Fatal(err)
	}
	if scope != "lab" || !reflect.DeepEqual(colls, []string{"items"}) {
		t.Errorf("expected scope lab, collections [items]; got %q, %v", scope, colls)
	}
}
