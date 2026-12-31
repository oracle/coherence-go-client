/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"slices"
	"testing"

	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

type localRecord struct {
	Priority int32 `json:"priority,omitempty"`
	Label    *string
	Balance  int64
	Ignored  int32 `json:"-"`
}

func TestLocalEntryFilters(t *testing.T) {
	const wide int64 = 1 << 53
	labels := []string{"a", "b"}
	key := e.Key[string]()
	priority := e.Extract[int32]("priority")
	balance := e.Extract[int64]("Balance")
	label := e.Extract[string]("Label")
	choose := f.All(f.In(key, labels), f.Between(priority, 1, 4), f.Greater(balance, wide), f.IsNil(label))
	match, err := f.CompileLocalEntry[string, localRecord](choose)
	if err != nil {
		t.Fatal(err)
	}
	labels[0] = "x"
	r := &localRecord{Priority: 4, Balance: wide + 1}
	if !match("a", r) || match("x", r) || match("b", nil) {
		t.Fatal("key, snapshot, bounds or null changed")
	}
	r.Balance--
	if match("a", r) {
		t.Fatal("rounded wide integer")
	}
	r.Balance++
	r.Label = &labels[1]
	if match("b", r) {
		t.Fatal("pointer still null")
	}
	isNull, err := f.CompileLocalEntry[string, localRecord](f.And(f.Equal(key, "n"), f.IsNil(label)))
	if err != nil || !isNull("n", nil) || !isNull("n", &localRecord{}) || isNull("m", nil) {
		t.Fatal(err)
	}
	byID, err := f.CompileLocalEntry[int64, int32](f.Xor(f.Equal(e.Key[int64](), wide), f.IsNotNil(e.Identity[int32]())))
	if err != nil || !byID(wide, nil) || byID(wide+1, nil) || byID(wide, &r.Priority) {
		t.Fatal(err)
	}
}

func TestLocalEntryFiltersInvalid(t *testing.T) {
	for _, bad := range []f.Filter{
		nil, f.Not(nil), f.Or(f.Always(), f.Present()), f.Equal(e.Key[int64](), 1),
		f.Equal(e.Key(e.Extract[string]("name")), "x"), f.Equal(e.Identity[string](), "x"),
		f.In(e.Key[string](), make([]string, 65536)), f.Equal(e.Key[string](), "\xff"),
		f.IsNil(e.Extract[string]("label")), f.IsNil(e.Extract[int32]("Ignored")),
		f.IsNil(e.Extract[int32]("Priority")), f.Equal(e.Extract[int64]("priority"), 1),
		f.IsNil(e.Extract[string]("Label.length()")), f.IsNil(e.Extract[int32]("x.y")),
		f.IsNil(e.Pof[int32](0)), f.Equal[int32](nil, 0),
	} {
		if _, err := f.CompileLocalEntry[string, localRecord](bad); err == nil {
			t.Errorf("accepted %#v", bad)
		}
	}
	type duplicated struct {
		A int32 `json:"B"`
		B int32
	}
	if _, err := e.LocalAccessor[int32, duplicated](e.Extract[int32]("B")); err == nil {
		t.Fatal("ambiguous tag")
	}
	var missing *ContinuousQueryCache[string, localRecord]
	if _, err := SelectLocalEntries(missing, f.Always(), e.Key[string](), true); err == nil {
		t.Fatal("nil view")
	}
}

func TestLocalEntryFiltersOrdered(t *testing.T) {
	// There is no cache connection. Work from one published local image.
	view := &ContinuousQueryCache[string, localRecord]{
		bc: &baseClient[string, localRecord]{keySerializer: NewSerializer[string]("json"), valueSerializer: NewSerializer[localRecord]("json")},
		image: viewImage{rows: map[string]string{
			"\x15\"z\"": "\x15{\"Label\":\"\U00010000\"}",
			"\x15\"a\"": "\x15{\"Label\":\"\U00010000\"}",
			"\x15\"b\"": "\x15{\"Label\":\"\ue000\"}",
			"\x15\"n\"": "\x15null",
			"\x15\"p\"": "\x15{}",
		}},
	}
	view.status.State = ViewReady
	label := e.Extract[string]("Label")
	for asc, want := range map[bool][]string{true: {"n", "p", "a", "z", "b"}, false: {"b", "a", "z", "n", "p"}} {
		rows, err := SelectLocalEntries(view, f.Always(), label, asc)
		if err != nil {
			t.Fatal(err)
		}
		var keys []string
		for _, row := range rows {
			keys = append(keys, row.Key)
			if row.Value != nil && row.Value.Label != nil {
				*row.Value.Label = "mutated"
			}
		}
		if !slices.Equal(keys, want) {
			t.Fatal(keys)
		}
	}
	rows, err := SelectLocalEntries(view, f.Less(label, "\ue000"), e.Key[string](), false)
	if err != nil || len(rows) != 2 || rows[0].Key != "z" || rows[1].Key != "a" {
		t.Fatal(rows, err)
	}
	if _, err = SelectLocalEntries(view, f.Never(), e.Extract[int32]("missing"), true); err == nil {
		t.Fatal("invalid ordering accepted")
	}
	view.status.State = ViewRecovering
	if _, err = SelectLocalEntries(view, f.Always(), label, true); !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(err)
	}
	view.status.State = ViewReady
	view.image = viewImage{rows: map[string]string{"\x15\"r\"": "\x15null"}}
	rows, err = SelectLocalEntries(view, f.IsNil(label), label, true)
	if err != nil || len(rows) != 1 || rows[0].Key != "r" || rows[0].Value != nil {
		t.Fatal(rows, err)
	}
	view.status.State = ViewClosed
	if _, err = SelectLocalEntries(view, f.Always(), label, true); !errors.Is(err, ErrViewClosed) {
		t.Fatal(err)
	}
}
