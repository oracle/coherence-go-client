/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"testing"

	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

type orderProperty struct {
	e.ValueExtractor[any, int32]
	raw string
}

func (o orderProperty) MarshalJSON() ([]byte, error) { return []byte(o.raw), nil }

type orderDocument string

func (o orderDocument) MarshalJSON() ([]byte, error)    { return []byte(o), nil }
func (orderDocument) Compare(int32, int32) (int, error) { return 0, nil }

func TestOrderInputs(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil)
	m, err := GetNamedMap[string, string](s, "order")
	if err != nil {
		t.Fatal(err)
	}
	id := e.Identity[int32]()
	for _, raw := range []string{
		`{"@class":"processor.ConditionalRemove","filter":{"@class":"filter.AlwaysFilter"}}`,
		`{"@class":"extractor.UniversalExtractor","name":""}`,
		`{"@class":"extractor.UniversalUpdater","name":"n"}`,
		`{"@class":"extractor.KeyExtractor","extractor":null}`,
		`{"@class":"extractor.MultiExtractor","extractors":[{"@class":"extractor.CompositeUpdater"}]}`,
	} {
		prop := orderProperty{id, raw}
		if _, err = s.serializeIndexExtractor(prop); err == nil {
			t.Errorf("index accepted %s", raw)
		}
		if _, err = s.serializeControl(p.ExtractWith[int32](prop)); err == nil {
			t.Errorf("processor accepted %s", raw)
		}
	}
	for _, bad := range []e.Comparator[int32]{
		e.ExtractorComparator[int32](nil, true), e.ExtractorComparator[int32](nil, false),
		orderDocument(`{"@class":"extractor.IdentityExtractor"}`),
		orderDocument(`{"@class":"util.comparator.SafeComparator","comparator":null}`),
		orderDocument(`{"@class":"comparator.ChainedComparator","comparators":[{"@class":"comparator.InverseComparator","comparator":{"@class":"comparator.ExtractorComparator"}}]}`),
	} {
		if _, err = NewEntryPager(m, f.Always(), 2, OrderBy(bad)); err == nil {
			t.Errorf("pager accepted %v", bad)
		}
	}
	for _, good := range []e.Comparator[int32]{
		e.Safe[int32](true), e.Inverse[int32](), e.ExtractorComparator(id, true),
		orderDocument(`{"@class":"app.Custom","comparator":null}`),
	} {
		if _, err = NewEntryPager(m, f.Always(), 2, OrderBy(good)); err != nil {
			t.Fatal(err)
		}
	}
}
