/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLocalExactScalars(t *testing.T) {
	t.Run("bool", func(t *testing.T) { checkLocalScalar(t, false, true) })
	t.Run("int8", func(t *testing.T) { checkLocalScalar(t, int8(-128), int8(127)) })
	t.Run("int16", func(t *testing.T) { checkLocalScalar(t, int16(-32768), int16(32767)) })
}

func checkLocalScalar[V f.LocalScalar](t *testing.T, lo, hi V) {
	t.Helper()
	id := e.Identity[V]()
	for _, tc := range []struct {
		filter             f.Filter
		null, lower, upper bool
	}{
		{f.All(), true, true, true}, {f.Any(), false, false, false},
		{f.Equal(id, lo), false, true, false}, {f.NotEqual(id, lo), true, false, true},
		{f.Less(id, hi), false, true, false}, {f.LessEqual(id, lo), false, true, false},
		{f.Greater(id, lo), false, false, true}, {f.GreaterEqual(id, hi), false, false, true},
		{f.Between(id, lo, hi), false, true, true}, {f.BetweenExclusive(id, lo, hi), false, false, false},
		{f.BetweenWithBounds(id, lo, hi, false, true), false, false, true},
		{f.In(id, []V{hi}), false, false, true}, {f.In(id, nil), false, false, false},
		{f.Or(f.IsNil(id), f.Equal(id, hi)), true, false, true},
		{f.Xor(f.IsNotNil(id), f.Equal(id, hi)), false, true, false},
	} {
		match, err := f.CompileLocal[V](tc.filter)
		if err != nil || match(nil) != tc.null || match(&lo) != tc.lower || match(&hi) != tc.upper {
			t.Fatalf("%T: %v", tc.filter, err)
		}
	}
	values := []V{lo}
	match, err := f.CompileLocal[V](f.In(id, values))
	if err != nil {
		t.Fatal(err)
	}
	values[0] = hi
	if !match(&lo) || match(&hi) {
		t.Fatal("membership changed after compilation")
	}
	byKey, err := f.CompileLocalEntry[V, int32](f.Equal(e.Key[V](), hi))
	if err != nil || !byKey(hi, nil) || byKey(lo, nil) {
		t.Fatal("key scalar changed", err)
	}
	if compareLocal(&lo, &hi) != -1 || compareLocal(&hi, &lo) != 1 || compareLocal(&lo, &lo) != 0 {
		t.Fatal("scalar ordering changed")
	}
}

type localTinyAlias int8

type localLeaf struct {
	Enabled *bool  `json:"enabled"`
	Tiny    int8   `json:"tiny"`
	Short   *int16 `json:"short"`
	Count   int32  `json:"count"`
	Alias   localTinyAlias
	Ignored bool `json:"-"`
	private bool
}

type localNested struct {
	Child   *localLeaf `json:"child"`
	Literal bool       `json:"child.enabled"`
	Map     map[string]bool
	List    []bool
	Nested  **localLeaf
}

func TestLocalNestedPaths(t *testing.T) {
	enabled, small := true, int16(-32768)
	row := &localNested{Child: &localLeaf{Enabled: &enabled, Tiny: -128, Short: &small, private: true}}
	read, err := e.LocalAccessor[string, localNested](e.Extract[bool]("child.enabled"))
	if err != nil || read("k", row) == nil || !*read("k", row) || read("k", nil) != nil || read("k", &localNested{}) != nil {
		t.Fatal("nested/null read", err)
	}
	literal, err := e.LocalAccessor[string, localNested](e.Universal[bool]("child.enabled"))
	if err != nil || literal("k", row) == nil || *literal("k", row) {
		t.Fatal("literal dotted field changed", err)
	}
	path := e.Chain[int16](e.Universal[any]("child"), e.Universal[int16]("short"))
	short, err := e.LocalAccessor[string, localNested](path)
	if err != nil || short("k", row) == nil || *short("k", row) != small {
		t.Fatal("heterogeneous chain", err)
	}
	if err := json.Unmarshal([]byte(`{"extractors":[]}`), path); err != nil {
		t.Fatal(err)
	}
	if short("k", row) == nil || *short("k", row) != small {
		t.Fatal("compiled path followed later selector mutation")
	}
	filter := f.All(f.Equal(e.Extract[bool]("child.enabled"), true), f.Equal(e.Extract[int8]("child.tiny"), -128), f.In(e.Extract[int16]("child.short"), []int16{-32768}))
	match, err := f.CompileLocalEntry[string, localNested](filter)
	if err != nil || !match("k", row) || match("k", nil) || match("k", &localNested{}) || !row.Child.private {
		t.Fatal("nested mixed scalar predicate", err)
	}
	row.Child.Enabled = nil
	isNull, err := f.CompileLocalEntry[string, localNested](f.IsNil(e.Extract[bool]("child.enabled")))
	if err != nil || !isNull("k", row) || !isNull("k", nil) || !isNull("k", &localNested{}) {
		t.Fatal("nil child or field", err)
	}
}

func TestLocalPathRejections(t *testing.T) {
	for _, path := range []string{"", "child.", "child..enabled", ".child.enabled", "child.enabled()", "child.private", "child.Ignored", "Map.flag", "List.flag", "Nested.enabled", "child.missing", "child.tiny"} {
		if _, err := e.LocalAccessor[string, localNested](e.Extract[bool](path)); err == nil {
			t.Errorf("accepted path %q", path)
		}
	}
	if _, err := e.LocalAccessor[string, localNested](e.Extract[int8]("child.Alias")); err == nil {
		t.Fatal("accepted named numeric type")
	}
	if _, err := f.CompileLocalEntry[string, localNested](f.Equal(e.Extract[int16]("child.tiny"), 1)); err == nil {
		t.Fatal("accepted mixed numeric width")
	}
	type duplicate struct {
		A bool `json:"B"`
		B bool
	}
	type ambiguous struct{ Child duplicate }
	if _, err := e.LocalAccessor[string, ambiguous](e.Extract[bool]("Child.B")); err == nil {
		t.Fatal("accepted ambiguous nested tag")
	}
	type embedded struct{ localLeaf }
	if _, err := e.LocalAccessor[string, embedded](e.Extract[int8]("tiny")); err == nil {
		t.Fatal("accepted promoted field")
	}
	for _, predicate := range []f.Filter{f.Equal(e.Extract[bool]("child.enabled"), true), f.Equal(e.Extract[int32]("child.count"), 1)} {
		if _, _, err := f.SplitRecordProposal[localNested](predicate, "json"); err == nil {
			t.Fatal("local selector expanded proposed-write admission")
		}
	}
}

type localPathNode struct {
	Next  *localPathNode `json:"next"`
	Value int16          `json:"value"`
}

func TestLocalPathBudget(t *testing.T) {
	root := &localPathNode{}
	tail := root
	for range 63 {
		tail.Next = &localPathNode{}
		tail = tail.Next
	}
	tail.Value = 42
	read, err := e.LocalAccessor[string, localPathNode](e.Extract[int16](strings.Repeat("next.", 63) + "value"))
	if err != nil || read("k", root) == nil || *read("k", root) != 42 {
		t.Fatal("64-step boundary", err)
	}
	if _, err := e.LocalAccessor[string, localPathNode](e.Extract[int16](strings.Repeat("next.", 64) + "value")); err == nil {
		t.Fatal("accepted 65 steps")
	}
	var nested e.ValueExtractor[any, int16] = e.Universal[int16]("value")
	for range 64 {
		nested = e.Chain[int16](nested)
	}
	if _, err := e.LocalAccessor[string, localPathNode](nested); err != nil {
		t.Fatal("64 nested wrappers", err)
	}
	if _, err := e.LocalAccessor[string, localPathNode](e.Chain[int16](nested)); err == nil {
		t.Fatal("accepted 65 nested wrappers")
	}
}

func TestLocalNestedOrderAndOwnership(t *testing.T) {
	view := &ContinuousQueryCache[string, localNested]{
		bc: &baseClient[string, localNested]{keySerializer: NewSerializer[string]("json"), valueSerializer: NewSerializer[localNested]("json")},
		image: viewImage{rows: map[string]string{
			"\x15\"a\"": "\x15{\"child\":{\"enabled\":false}}",
			"\x15\"z\"": "\x15{\"child\":{\"enabled\":false}}",
			"\x15\"b\"": "\x15{\"child\":{\"enabled\":true}}",
			"\x15\"n\"": "\x15null", "\x15\"p\"": "\x15{}", "\x15\"q\"": "\x15{\"child\":{}}",
		}},
	}
	view.status.State = ViewReady
	selector := e.Extract[bool]("child.enabled")
	for asc, want := range map[bool][]string{true: {"n", "p", "q", "a", "z", "b"}, false: {"b", "a", "z", "n", "p", "q"}} {
		rows, err := SelectLocalEntries(view, f.Always(), selector, asc)
		if err != nil {
			t.Fatal(err)
		}
		keys := make([]string, len(rows))
		for i, row := range rows {
			keys[i] = row.Key
			if row.Value != nil && row.Value.Child != nil && row.Value.Child.Enabled != nil {
				*row.Value.Child.Enabled = !*row.Value.Child.Enabled
			}
		}
		if !slices.Equal(keys, want) {
			t.Fatal("Boolean/null/key tie order", keys)
		}
	}
	rows, err := SelectLocalEntries(view, f.Equal(selector, true), e.Key[string](), true)
	if err != nil || len(rows) != 1 || rows[0].Key != "b" {
		t.Fatal("detached nested mutation leaked", rows, err)
	}
}
