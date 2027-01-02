/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func testNativeOperations(t *testing.T, ctx context.Context, s, observer *coherence.Session) {
	c, err := coherence.GetNamedCache[string, int64](s, "operations")
	check(t, err)
	const wide int64 = 9007199254740993
	id := extractors.Identity[int64]()
	check(t, c.PutAll(ctx, map[string]int64{"wide": wide, "zero": 0, "two": 2}))
	if n, e := c.Size(ctx); e != nil || n != 3 {
		t.Fatalf("size %d %v", n, e)
	}
	if ok, e := c.ContainsValue(ctx, wide); e != nil || !ok {
		t.Fatalf("contains value %v %v", ok, e)
	}
	if ok, e := c.ContainsEntry(ctx, "zero", 0); e != nil || !ok {
		t.Fatalf("contains entry %v %v", ok, e)
	}
	rows := map[string]int64{}
	if row := <-c.GetAll(ctx, []string{"zero", "zero"}); row == nil || row.Err == nil {
		t.Fatal("duplicate key accepted")
	}
	for r := range c.GetAll(ctx, []string{"missing", "zero", "wide"}) {
		check(t, r.Err)
		rows[r.Key] = r.Value
	}
	if z, ok := rows["zero"]; !ok || z != 0 || len(rows) != 2 || rows["wide"] != wide {
		t.Fatalf("GetAll %v", rows)
	}
	check(t, coherence.AddIndex(ctx, c, id, true))
	greater := filters.Greater(id, int64(1))
	sum, e := coherence.AggregateFilter(ctx, c, greater, aggregators.LongSum(id))
	check(t, e)
	if sum == nil || *sum != wide+2 {
		t.Fatalf("sum %v", sum)
	}
	for _, keys := range [][]string{{"two", "wide"}, {}} {
		n, e := coherence.AggregateKeys(ctx, c, keys, aggregators.Count())
		check(t, e)
		if n == nil || *n != int64(len(keys)) {
			t.Fatalf("count %v", n)
		}
	}
	n, e := coherence.Aggregate(ctx, c, aggregators.Count())
	check(t, e)
	if n == nil || *n != 3 {
		t.Fatal("count all")
	}
	pager, e := coherence.NewValuePager(c, greater, 1, coherence.OrderBy(extractors.Inverse[int64]()))
	check(t, e)
	for _, want := range []int64{wide, 2} {
		page, err := pager.Next(ctx)
		check(t, err)
		if len(page) != 1 || page[0] == nil || *page[0] != want {
			t.Fatalf("wide value order %v", page)
		}
	}
	ordered, e := coherence.QueryEntriesBy(ctx, c, greater, coherence.QueryLimits{MaxRows: 2, MaxBytes: 1024}, id, false)
	check(t, e)
	if len(ordered) != 2 || ordered[0].Key != "wide" || *ordered[1].Value != 2 {
		t.Fatalf("ordered %v", ordered)
	}
	for _, limits := range []coherence.QueryLimits{{MaxRows: 2, MaxBytes: 1024}, {MaxRows: 3, MaxBytes: 1}} {
		got, e := coherence.QueryEntriesOrdered(ctx, c, nil, limits, nil)
		if !errors.Is(e, coherence.ErrQueryLimit) || got != nil {
			t.Fatalf("expected no publication on overflow: %v %v", got, e)
		}
	}
	selected := filters.InKeySet(filters.Always(), "two", "missing")
	var count int
	for v, e := range coherence.StreamValues(ctx, c, selected) {
		check(t, e)
		if v == nil || *v != 2 {
			t.Fatal("projection")
		}
		count++
	}
	if count != 1 {
		t.Fatal("restricted query")
	}
	rec, e := coherence.ReconcileRows(ctx, c, nil, []string{"zero", "two", "missing", "zero"})
	check(t, e)
	if len(rec) != 2 || rec[0].Key != "zero" || rec[1].Key != "two" {
		t.Fatalf("repair %v", rec)
	}
	count = 0
	for r, e := range coherence.PagedEntries(ctx, c) {
		check(t, e)
		if r.Value == nil {
			t.Fatal("value")
		}
		count++
	}
	if count != 3 {
		t.Fatalf("pages %d", count)
	}
	check(t, coherence.RemoveIndex(ctx, c, id))
	read := processors.ExtractWith(id)
	got, e := coherence.Invoke[string, int64, int64](ctx, c, "wide", read)
	check(t, e)
	if got == nil || *got != wide {
		t.Fatal("extract")
	}
	for _, stream := range []<-chan *coherence.StreamedEntry[string, int64]{
		coherence.InvokeAllKeys[string, int64, int64](ctx, c, []string{"two", "wide"}, read),
		coherence.InvokeAllFilter[string, int64, int64](ctx, c, greater, read),
	} {
		var total int64
		for r := range stream {
			check(t, r.Err)
			total += r.Value
		}
		if total != wide+2 {
			t.Fatalf("invoke %d", total)
		}
	}
	_, e = coherence.Invoke[string, int64, int64](ctx, c, "two", processors.ConditionalPut(filters.Always(), int64(3)))
	check(t, e)
	if ok, e := c.ReplaceMapping(ctx, "two", 2, 8); e != nil || ok {
		t.Fatalf("mismatch %v %v", ok, e)
	}
	if ok, e := c.ReplaceMapping(ctx, "two", 3, 8); e != nil || !ok {
		t.Fatalf("replace %v %v", ok, e)
	}
	old, e := c.Replace(ctx, "two", 10)
	check(t, e)
	if old == nil || *old != 8 {
		t.Fatal("previous")
	}
	if old, e = c.PutIfAbsent(ctx, "wide", 10); e != nil || old == nil || *old != wide {
		t.Fatalf("put if absent %v %v", old, e)
	}
	if ok, e := c.RemoveMapping(ctx, "two", 10); e != nil || !ok {
		t.Fatalf("remove %v %v", ok, e)
	}
	check(t, c.Clear(ctx))
	if empty, e := c.IsEmpty(ctx); e != nil || !empty {
		t.Fatalf("empty %v %v", empty, e)
	}
	if ready, e := c.IsReady(ctx); e != nil || !ready {
		t.Fatalf("v11 readiness: %v", e)
	}
	if v, e := coherence.Aggregate(ctx, c, aggregators.LongMax(id)); e != nil || v != nil {
		t.Fatalf("empty maximum %v %v", v, e)
	}
	testNullAndBinary(t, ctx, s, observer)
	testExpiry(t, ctx, s, observer)
	testAssociated(t, ctx, s)
	testDistinctWidths(t, ctx, s)
	testPartial(t, ctx, s)
}

type associated composite

func (k associated) GetAssociatedKey() any { return k.Tenant }

func testAssociated(t *testing.T, ctx context.Context, s *coherence.Session) {
	c, e := coherence.GetNamedMap[associated, int64](s, "associated")
	check(t, e)
	first, second := associated{"north", 100}, associated{"north", 200}
	if v, ok, e := c.Lookup(ctx, first); e != nil || !ok || v == nil || *v != 71 {
		t.Fatalf("Java association %v %v", ok, e)
	}
	check(t, c.PutAll(ctx, map[associated]int64{first: 73, second: 79}))
	seen := make(map[associated]int64)
	for r := range c.GetAll(ctx, []associated{first, second}) {
		check(t, r.Err)
		seen[r.Key] = r.Value
	}
	if seen[first] != 73 || seen[second] != 79 {
		t.Fatalf("associated rows %v", seen)
	}
	keys := map[associated]bool{}
	for r := range c.KeySetFilter(ctx, filters.InKeySet(filters.Always(), first, second)) {
		check(t, r.Err)
		keys[r.Key] = true
	}
	if len(keys) != 2 || !keys[first] || !keys[second] {
		t.Fatalf("associated keys %v", keys)
	}
	testBundledAssociation(t, ctx, c, first, second)
}

func testDistinctWidths(t *testing.T, ctx context.Context, s *coherence.Session) {
	c, e := coherence.GetNamedCache[any, string](s, "widths")
	check(t, e)
	check(t, c.PutAll(ctx, map[any]string{int32(42): "integer", int64(42): "long"}))
	got := map[any]string{}
	for r := range c.GetAll(ctx, []any{int32(42), int64(42)}) {
		check(t, r.Err)
		got[r.Key] = r.Value
	}
	if got[int32(42)] != "integer" || got[int64(42)] != "long" {
		t.Fatalf("key width %v", got)
	}
	keys := map[any]bool{}
	for r := range c.KeySet(ctx) {
		check(t, r.Err)
		keys[r.Key] = true
	}
	if len(keys) != 2 || !keys[int32(42)] || !keys[int64(42)] {
		t.Fatalf("key widths %v", keys)
	}
	next, stop := iter.Pull2(coherence.StreamKeys(ctx, c, nil))
	defer stop()
	if _, err, ok := next(); !ok || err != nil {
		t.Fatalf("first key %v %v", ok, err)
	}
	c.Release()
	if _, err, ok := next(); !ok || !errors.Is(err, coherence.ErrReleased) {
		t.Fatalf("key after release %v %v", ok, err)
	}
}

func testPartial(t *testing.T, ctx context.Context, s *coherence.Session) {
	c, e := coherence.GetNamedMap[int32, string](s, "pages")
	check(t, e)
	payload := "-" + strings.Repeat("x", 4096)
	checkRows := func(rows <-chan *coherence.StreamedEntry[int32, string]) {
		t.Helper()
		seen := map[int32]bool{}
		for r := range rows {
			check(t, r.Err)
			if seen[r.Key] || r.Value != strconv.Itoa(int(r.Key))+payload {
				t.Fatalf("unexpected row %d", r.Key)
			}
			seen[r.Key] = true
		}
		if len(seen) != 257 {
			t.Fatalf("expected 257 keys, got %d", len(seen))
		}
	}
	checkRows(c.EntrySet(ctx))
	checkRows(coherence.InvokeAll[int32, string, string](ctx, c, processors.ExtractWith(extractors.Identity[string]())))
	t.Log("CE 26.10 verified 257 partitioned query and processor rows, conditional operations, expiry and key association")
}

func testNullAndBinary(t *testing.T, ctx context.Context, s, observer *coherence.Session) {
	c, err := coherence.GetNamedCache[string, pof.RawValue](s, "nulls")
	check(t, err)
	n := encoded(t, nil)
	check(t, c.PutAll(ctx, map[string]pof.RawValue{"a": n, "b": n, "c": n}))
	count := 0
	for row := range c.GetAll(ctx, []string{"a", "b", "absent"}) {
		check(t, row.Err)
		if !bytes.Equal(row.Value.Bytes(), n.Bytes()) {
			t.Fatal("null lost")
		}
		count++
	}
	if count != 2 {
		t.Fatalf("nulls %d", count)
	}
	if ok, e := c.RemoveMapping(ctx, "absent", n); e != nil || ok {
		t.Fatalf("absent %v %v", ok, e)
	}
	if ok, e := c.RemoveMapping(ctx, "a", n); e != nil || !ok {
		t.Fatalf("null %v %v", ok, e)
	}
	if ok, e := c.ReplaceMapping(ctx, "b", n, encoded(t, int32(7))); e != nil || !ok {
		t.Fatalf("replace null %v %v", ok, e)
	}
	if _, e := c.PutIfAbsentWithExpiry(ctx, "c", encoded(t, int64(41)), coherence.ExpiryNever); e != nil {
		t.Fatal(e)
	}
	if v, ok, e := c.Lookup(ctx, "c"); e != nil || !ok || v == nil || !bytes.Equal(v.Bytes(), encoded(t, int64(41)).Bytes()) {
		t.Fatalf("conditional null %v %v", ok, e)
	}
	b, err := coherence.GetNamedCache[pof.BinaryKey, pof.Binary](s, "binary")
	check(t, err)
	key := pof.BinaryKey("\x0d\x15\x00")
	value := pof.Binary{13, 21, 0, 255}
	check(t, b.PutAll(ctx, map[pof.BinaryKey]pof.Binary{key: value}))
	other, e := coherence.GetNamedMap[pof.BinaryKey, pof.Binary](observer, "binary")
	check(t, e)
	got, ok, e := other.Lookup(ctx, key)
	check(t, e)
	if !ok || got == nil || !bytes.Equal(*got, value) {
		t.Fatal("Binary identity")
	}
}

func testExpiry(t *testing.T, ctx context.Context, s, observer *coherence.Session) {
	const ttl = 1500 * time.Millisecond
	c, err := coherence.GetNamedCache[string, int32](s, "expiry", coherence.WithExpiry(ttl))
	check(t, err)
	if _, e := coherence.GetNamedCache[string, int32](s, "expiry", coherence.WithExpiry(0)); e == nil {
		t.Fatal("inconsistent expiry")
	}
	other, err := coherence.GetNamedMap[string, int32](observer, "expiry")
	check(t, err)
	_, err = c.Put(ctx, "default", 1)
	check(t, err)
	_, err = c.PutWithExpiry(ctx, "forever", 42, coherence.ExpiryNever)
	check(t, err)
	check(t, c.PutAllWithExpiry(ctx, map[string]int32{"batch": 2, "extra": 3}, ttl))
	old, e := c.PutIfAbsentWithExpiry(ctx, "conditional", 4, ttl)
	check(t, e)
	if old != nil {
		t.Fatal("insertion")
	}
	old, e = c.PutIfAbsentWithExpiry(ctx, "forever", 5, ttl)
	check(t, e)
	if old == nil || *old != 42 {
		t.Fatal("replacement")
	}
	for key, want := range map[string]int32{"default": 1, "batch": 2, "extra": 3, "conditional": 4, "forever": 42} {
		got, found, e := other.Lookup(ctx, key)
		check(t, e)
		if !found || got == nil || *got != want {
			t.Fatalf("initial %s %v", key, got)
		}
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		left := 0
		for _, key := range []string{"default", "batch", "extra", "conditional"} {
			if _, ok, e := other.Lookup(ctx, key); e != nil {
				t.Fatal(e)
			} else if ok {
				left++
				if time.Now().After(deadline) {
					t.Fatalf("still present %s", key)
				}
			}
		}
		if left == 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	got, ok, e := other.Lookup(ctx, "forever")
	check(t, e)
	if !ok || got == nil || *got != 42 {
		t.Fatal("failed condition changed expiry")
	}
}
