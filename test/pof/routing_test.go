/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"maps"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
)

// The fixture can expose only the legacy NamedCacheService. Always check
// the negotiated transport so a regression cannot silently test the other one.
func checkNegotiated(t *testing.T, s *coherence.Session, format string) {
	t.Helper()
	var protocol int32 = 1
	switch os.Getenv("GO_POF_TEST_PROTOCOL") {
	case "0":
		protocol = 0
	case "", "1":
	default:
		t.Fatal("GO_POF_TEST_PROTOCOL must be 0 or 1")
	}
	if s.GetProtocolVersion() != protocol || s.GetOptions().Format != format {
		t.Fatalf("expected v%d %s, got v%d %s", protocol, format, s.GetProtocolVersion(), s.GetOptions().Format)
	}
}

func TestLiveSessionRouting(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("set GO_POF_TEST_ADDRESS to the isolated conversion fixture")
	}
	for _, format := range []string{"pof", "json"} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			checkNegotiated(t, s, format)
			for _, storage := range []string{"pof", "java"} {
				t.Run(storage, func(t *testing.T) {
					name := storage + "-go-routing-" + uuid.NewString()
					t.Logf("v%d, client=%s storage=%s name=%s", s.GetProtocolVersion(), format, storage, name)
					m, err := coherence.GetNamedMap[string, int64](s, name+"-map")
					if err != nil {
						t.Fatal(err)
					}
					cache, err := coherence.GetNamedCache[string, int64](s, name+"-cache")
					if err != nil {
						t.Fatal(err)
					}
					for _, handle := range []coherence.NamedMap[string, int64]{m, cache} {
						checkRoutes(t, ctx, handle)
						if s.GetProtocolVersion() == 1 {
							checkDestroyAndReuse(t, ctx, s, handle)
						} else if err := handle.Destroy(ctx); err != nil {
							t.Fatal(err)
						}
					}
				})
			}
		})
	}
}

// Reuse the name without a delay or a lifecycle-event barrier. A marker
// distinguishes an empty replacement from merely reopening the old cache.
func checkDestroyAndReuse(t *testing.T, ctx context.Context, s *coherence.Session, old coherence.NamedMap[string, int64]) {
	t.Helper()
	if _, err := old.Put(ctx, "marker", 7); err != nil {
		t.Fatal(err)
	}
	if err := old.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
	fresh, err := coherence.GetNamedCache[string, int64](s, old.Name())
	if err != nil {
		t.Fatal(err)
	}
	if present, err := fresh.ContainsKey(ctx, "marker"); err != nil || present {
		t.Fatalf("old marker after Destroy: %t, %v", present, err)
	}
	if _, err = fresh.Put(ctx, "marker", 9); err != nil {
		t.Fatal(err)
	}
	if v, err := fresh.Get(ctx, "marker"); err != nil || v == nil || *v != 9 {
		t.Fatalf("replacement read: %v, %v", v, err)
	}
	if err = fresh.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
}

func checkRoutes(t *testing.T, ctx context.Context, m coherence.NamedMap[string, int64]) {
	t.Helper()
	if old, err := m.PutIfAbsent(ctx, "a", 42); err != nil || old != nil {
		t.Fatalf("insert missing: %v, %v", old, err)
	}
	if old, err := m.PutIfAbsent(ctx, "a", 1); err != nil || old == nil || *old != 42 {
		t.Fatalf("keep previous: %v, %v", old, err)
	}
	events := make(chan coherence.MapEvent[string, int64], 1)
	listener := coherence.NewMapListener[string, int64]().OnUpdated(func(e coherence.MapEvent[string, int64]) {
		events <- e
	})
	if err := m.AddKeyListener(ctx, listener, "a"); err != nil {
		t.Fatal(err)
	}
	if ok, err := m.ReplaceMapping(ctx, "a", 99, 1); err != nil || ok {
		t.Fatalf("replace mismatch: %t, %v", ok, err)
	}
	if ok, err := m.ReplaceMapping(ctx, "a", 42, 43); err != nil || !ok {
		t.Fatalf("replace match: %t, %v", ok, err)
	}
	checkUpdate(t, ctx, events)
	if err := m.RemoveKeyListener(ctx, listener, "a"); err != nil {
		t.Fatal(err)
	}
	if old, err := m.Replace(ctx, "a", 0); err != nil || old == nil || *old != 43 {
		t.Fatalf("replace previous: %v, %v", old, err)
	}
	if got, err := m.Get(ctx, "a"); err != nil || got == nil || *got != 0 {
		t.Fatalf("present zero: %v, %v", got, err)
	}
	if ok, err := m.ContainsEntry(ctx, "a", 0); err != nil || !ok {
		t.Fatalf("contains entry: %t, %v", ok, err)
	}
	if ok, err := m.ContainsValue(ctx, 0); err != nil || !ok {
		t.Fatalf("contains value: %t, %v", ok, err)
	}
	if err := m.PutAll(ctx, map[string]int64{"b": 43}); err != nil {
		t.Fatal(err)
	}
	checkPages(t, ctx, m)
	if old, err := m.Put(ctx, "b", 44); err != nil || old == nil || *old != 43 {
		t.Fatalf("put previous: %v, %v", old, err)
	}
	if old, err := m.Remove(ctx, "b"); err != nil || old == nil || *old != 44 {
		t.Fatalf("remove previous: %v, %v", old, err)
	}
	if ok, err := m.RemoveMapping(ctx, "a", 99); err != nil || ok {
		t.Fatalf("remove mismatch: %t, %v", ok, err)
	}
	if ok, err := m.RemoveMapping(ctx, "a", 0); err != nil || !ok {
		t.Fatalf("remove match: %t, %v", ok, err)
	}
	if got, err := m.Get(ctx, "a"); err != nil || got != nil {
		t.Fatalf("absent get: %v, %v", got, err)
	}
}

func checkUpdate(t *testing.T, ctx context.Context, events <-chan coherence.MapEvent[string, int64]) {
	t.Helper()
	select {
	case event := <-events:
		if k, err := event.Key(); err != nil || k == nil || *k != "a" {
			t.Fatalf("event key %v: %v", k, err)
		}
		if old, err := event.OldValue(); err != nil || old == nil || *old != 42 {
			t.Fatalf("event old value %v: %v", old, err)
		}
		if next, err := event.NewValue(); err != nil || next == nil || *next != 43 {
			t.Fatalf("event new value %v: %v", next, err)
		}
	case <-ctx.Done():
		t.Fatalf("waiting for map event: %v", ctx.Err())
	}
}

func checkPages(t *testing.T, ctx context.Context, m coherence.NamedMap[string, int64]) {
	t.Helper()
	var keys []string
	for k := range m.KeySet(ctx) {
		if k.Err != nil {
			t.Fatal(k.Err)
		}
		keys = append(keys, k.Key)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"a", "b"}) {
		t.Fatalf("paged keys: %v", keys)
	}
	var values []int64
	for v := range m.Values(ctx) {
		if v.Err != nil || v.IsValueEmpty {
			t.Fatalf("paged value: %+v", v)
		}
		values = append(values, v.Value)
	}
	slices.Sort(values)
	if !slices.Equal(values, []int64{0, 43}) {
		t.Fatalf("paged values: %v", values)
	}
	check := func(entries <-chan *coherence.StreamedEntry[string, int64]) {
		t.Helper()
		got := map[string]int64{}
		for e := range entries {
			if e.Err != nil {
				t.Fatal(e.Err)
			}
			got[e.Key] = e.Value
		}
		if !maps.Equal(got, map[string]int64{"a": 0, "b": 43}) {
			t.Fatalf("entries: %v", got)
		}
	}
	check(m.EntrySet(ctx))
	check(m.GetAll(ctx, keys))
}
