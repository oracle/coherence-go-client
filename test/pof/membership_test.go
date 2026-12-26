/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

const (
	removals = filters.MaskDeleted | filters.MaskUpdatedLeft
	upserts  = filters.MaskInserted | filters.MaskUpdatedEntered | filters.MaskUpdatedWithin
)

func aboveTen() filters.Filter {
	return filters.Greater(extractors.Identity[int32](), int32(10))
}

func TestLiveMembership(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("set GO_POF_TEST_ADDRESS to the isolated conversion fixture")
	}
	for _, format := range []string{"json", "pof"} {
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		s, err := coherence.NewSession(ctx, coherence.WithPlainText(), coherence.WithAddress(address), coherence.WithFormat(format))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		checkNegotiated(t, s, format)
		for _, storage := range []string{"pof", "java"} {
			t.Run(format+"/"+storage+"/presence", func(t *testing.T) {
				checkPresence(t, ctx, s, storage, []int{0, 1, 2})
				checkPresence(t, ctx, s, storage, []int32{0, 1, 2})
				checkPresence(t, ctx, s, storage, []bool{false, true})
			})
			for name, check := range map[string]func(*testing.T, context.Context, coherence.NamedCache[string, int32]){
				"query": checkRepair, "transitions": checkMembership, "lite": checkLiteRemoval,
			} {
				t.Run(format+"/"+storage+"/"+name, func(t *testing.T) {
					cache, err := coherence.GetNamedCache[string, int32](s, storage+"-membership-"+uuid.NewString())
					if err != nil {
						t.Fatal(err)
					}
					defer func() {
						if err := cache.Destroy(ctx); err != nil {
							t.Error(err)
						}
					}()
					check(t, ctx, cache)
				})
			}
		}
	}
}

func checkPresence[K comparable](t *testing.T, ctx context.Context, s *coherence.Session, storage string, keys []K) {
	t.Helper()
	cache, err := coherence.GetNamedCache[K, any](s, storage+"-presence-"+uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cache.Destroy(ctx); err != nil {
			t.Error(err)
		}
	}()
	if err = cache.PutAll(ctx, map[K]any{keys[0]: nil, keys[1]: false}); err != nil {
		t.Fatal(err)
	}
	var empty, falses int
	for item := range cache.ValuesFilter(ctx, filters.Always()) {
		if item.Err != nil {
			t.Fatal(item.Err)
		}
		if item.IsValueEmpty {
			empty++
		} else if item.Value == false {
			falses++
		}
	}
	if empty != 1 || falses != 1 {
		t.Fatalf("filtered values: null=%d false=%d", empty, falses)
	}
	got, err := coherence.ReconcileEntries(ctx, cache, filters.Always(), keys)
	if err != nil || !maps.Equal(got, map[K]any{keys[0]: nil, keys[1]: false}) {
		t.Fatalf("present null and false: %v %v", got, err)
	}
}

func checkRepair(t *testing.T, ctx context.Context, cache coherence.NamedCache[string, int32]) {
	if err := cache.PutAll(ctx, map[string]int32{"in": 12, "out": 11, "gone": 11, "other": 25}); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Put(ctx, "out", 8); err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Remove(ctx, "gone"); err != nil {
		t.Fatal(err)
	}
	query := func(f filters.Filter) map[string]int32 {
		t.Helper()
		got := map[string]int32{}
		for e := range cache.EntrySetFilter(ctx, f) {
			if e.Err != nil {
				t.Fatal(e.Err)
			}
			got[e.Key] = e.Value
		}
		return got
	}
	all := query(aboveTen())
	if !maps.Equal(all, map[string]int32{"in": 12, "other": 25}) {
		t.Fatalf("full query: %v", all)
	}
	delete(all, "other")
	if got := query(filters.InKeySet(aboveTen(), "in", "out", "gone", "missing")); !maps.Equal(all, got) {
		t.Fatalf("restricted query: %v want %v", got, all)
	}
	keys := []string{"in", "out", "gone", "missing", "in"}
	for i := range 256 {
		keys = append(keys, fmt.Sprint(i))
	}
	keys = append(keys, "other")
	all["other"] = 25
	if got, err := coherence.ReconcileEntries(ctx, cache, aboveTen(), keys); err != nil || !maps.Equal(got, all) {
		t.Fatalf("repair: %v %v", got, err)
	}
	if _, err := cache.Put(ctx, "<zero>🥁", 0); err != nil {
		t.Fatal(err)
	}
	if got, err := coherence.ReconcileEntries(ctx, cache, filters.Always(), []string{"<zero>🥁", "gone"}); err != nil || !maps.Equal(got, map[string]int32{"<zero>🥁": 0}) {
		t.Fatalf("present zero: %v %v", got, err)
	}

}

type change struct {
	mask  filters.MapEventMask
	event coherence.MapEvent[string, int32]
}

func subscribe(t *testing.T, ctx context.Context, cache coherence.NamedCache[string, int32], ch chan<- change, mask filters.MapEventMask) func() {
	t.Helper()
	listener := coherence.NewMapListener[string, int32]().OnAny(func(e coherence.MapEvent[string, int32]) {
		select {
		case ch <- change{mask, e}:
		case <-ctx.Done():
		}
	})
	filter := filters.NewEventFilter(mask, aboveTen())
	var err error
	if mask == removals {
		err = cache.AddFilterListenerLite(ctx, listener, filter)
	} else {
		err = cache.AddFilterListener(ctx, listener, filter)
	}
	if err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := cache.RemoveFilterListener(ctx, listener, filter); err != nil {
			t.Error(err)
		}
	}
}

func expectChange(t *testing.T, ctx context.Context, ch <-chan change, key string, mask filters.MapEventMask, kind coherence.MapEventType) coherence.MapEvent[string, int32] {
	t.Helper()
	select {
	case c := <-ch:
		k, err := c.event.Key()
		if err != nil || k == nil || *k != key || c.mask != mask || c.event.Type() != kind {
			t.Fatalf("want %s mask %#x %s, got %v mask %#x %s: %v", key, mask, kind, k, c.mask, c.event.Type(), err)
		}
		return c.event
	case <-ctx.Done():
		t.Fatalf("waiting for %s %#x %s: %v", key, mask, kind, ctx.Err())
		return nil
	}
}

// S3 RecoveryFixtureCheck uses nil, 8, 9, 11 and 12. Zero denotes absence here.
func checkMembership(t *testing.T, ctx context.Context, cache coherence.NamedCache[string, int32]) {
	cases := []struct {
		before, after int32
		mask          filters.MapEventMask
	}{
		{0, 8, 0}, {0, 12, upserts}, {9, 0, 0}, {9, 8, 0}, {9, 12, upserts}, {11, 0, removals}, {11, 8, removals}, {11, 12, upserts},
	}
	put := func(key string, v int32) {
		t.Helper()
		if v == 0 {
			if _, err := cache.Remove(ctx, key); err != nil {
				t.Fatal(err)
			}
		} else if _, err := cache.Put(ctx, key, v); err != nil {
			t.Fatal(err)
		}
	}
	for i, c := range cases {
		if c.before != 0 {
			put(fmt.Sprint(i), c.before)
		}
	}
	ch := make(chan change, 32)
	defer subscribe(t, ctx, cache, ch, removals)()
	defer subscribe(t, ctx, cache, ch, upserts)()
	for i, c := range cases {
		key := fmt.Sprint(i)
		put(key, c.after)
		var kind = coherence.EntryUpdated
		if c.before == 0 {
			kind = coherence.EntryInserted
		} else if c.after == 0 {
			kind = coherence.EntryDeleted
		}
		if c.mask != 0 {
			event := expectChange(t, ctx, ch, key, c.mask, kind)
			if c.mask == upserts {
				if v, err := event.NewValue(); err != nil || v == nil || *v != c.after {
					t.Fatalf("%s new %v %v", key, v, err)
				}
				v, err := event.OldValue()
				if err != nil || (c.before == 0) != (v == nil) || (v != nil && *v != c.before) {
					t.Fatalf("%s old %v %v", key, v, err)
				}
			}
		}
		// Bound ignored events by observing a following change on the same key.
		put(key, 31)
		marker := coherence.EntryUpdated
		if c.after == 0 {
			marker = coherence.EntryInserted
		}
		event := expectChange(t, ctx, ch, key, upserts, marker)
		if v, err := event.NewValue(); err != nil || v == nil || *v != 31 {
			t.Fatalf("marker %s: %v %v", key, v, err)
		}
		put(key, 0)
		expectChange(t, ctx, ch, key, removals, coherence.EntryDeleted)
	}
	if _, err := cache.PutWithExpiry(ctx, "expiry", 12, 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	expectChange(t, ctx, ch, "expiry", upserts, coherence.EntryInserted)
	expectChange(t, ctx, ch, "expiry", removals, coherence.EntryDeleted)
}

func checkLiteRemoval(t *testing.T, ctx context.Context, cache coherence.NamedCache[string, int32]) {
	ch := make(chan change, 2)
	defer subscribe(t, ctx, cache, ch, removals)()
	for _, v := range []int32{11, 8} {
		if _, err := cache.Put(ctx, "k", v); err != nil {
			t.Fatal(err)
		}
	}
	e := expectChange(t, ctx, ch, "k", removals, coherence.EntryUpdated)
	if old, err := e.OldValue(); err != nil || old != nil {
		t.Fatalf("lite old %v %v", old, err)
	}
	if next, err := e.NewValue(); err != nil || next != nil {
		t.Fatalf("lite new %v %v", next, err)
	}
}
