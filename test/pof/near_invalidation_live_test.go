/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"os"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveNearInvalidate(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the isolated storage and proxy fixture")
	}
	for _, store := range []string{"pof", "java"} {
		for _, kind := range []string{"map", "cache"} {
			for _, format := range []string{"json", "pof"} {
				t.Run(format+"/"+store+"/"+kind, func(t *testing.T) { liveInvalidate(t, address, store, kind, format) })
			}
		}
	}
}

func liveInvalidate(t *testing.T, address, store, kind, format string) {
	ctx, barrier, reader, m, writer := nearSessions[int32](t, address, store, kind, format, coherence.ListenAllInvalidate)
	stats := m.GetNearCacheStats()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	read := func(key string, expected int32, hit bool) {
		t.Helper()
		before := stats.GetCacheHits()
		v, err := m.GetOrDefault(ctx, key, -1)
		check(err)
		if v == nil || *v != expected || (stats.GetCacheHits() > before) != hit {
			t.Fatalf("Get(%s) = %v, expected %d, hit expected %v, stats %v", key, v, expected, hit, stats)
		}
	}
	events := make(chan string, 32)
	check(m.AddListenerLite(ctx, coherence.NewMapListener[string, int32]().OnAny(func(e coherence.MapEvent[string, int32]) {
		key, err := e.Key()
		if err != nil || key == nil {
			events <- "unknown"
			return
		}
		events <- *key
	})))
	observed := func(key string) {
		t.Helper()
		select {
		case got := <-events:
			if key != got {
				t.Fatalf("expected event for %s, got %s", key, got)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("missing event for", key)
		}
	}
	put := func(key string, value int32) {
		t.Helper()
		_, err := writer.Put(ctx, key, value)
		check(err)
		observed(key)
	}

	put("a", 1)
	put("b", 2)
	read("a", 1, false)
	read("b", 2, false)
	put("a", 3)
	read("a", 3, false)
	read("b", 2, true)

	// Deliver the actual event only after completion and the next read.
	// A same-name sibling without a front must protect the front too.
	var sibling coherence.NamedMap[string, int32]
	var err error
	if kind == "map" {
		sibling, err = coherence.GetNamedCache[string, int32](reader, m.Name())
	} else {
		sibling, err = coherence.GetNamedMap[string, int32](reader, m.Name())
	}
	check(err)
	for i, source := range []coherence.NamedMap[string, int32]{m, sibling} {
		next := int32(4 + i)
		held := make(chan func() error, 1)
		barrier.event <- held
		_, err = source.Put(ctx, "a", next)
		check(err)
		select {
		case release := <-held:
			read("a", next, false)
			read("b", 2, true)
			check(release())
		case <-time.After(5 * time.Second):
			t.Fatal("no delayed event")
		}
		observed("a")
		read("a", next, false)
	}
	previous, err := m.PutIfAbsent(ctx, "b", 15)
	check(err)
	if previous == nil || *previous != 2 {
		t.Fatal("missing previous value")
	}
	read("b", 2, false)
	check(m.PutAll(ctx, map[string]int32{"a": 6}))
	observed("a")
	read("a", 6, false)
	read("b", 2, true)
	ok, err := m.ReplaceMapping(ctx, "a", 0, 7)
	check(err)
	if ok {
		t.Fatal("unexpected conditional replacement")
	}
	read("a", 6, false)
	ok, err = writer.ReplaceMapping(ctx, "a", 6, 7)
	check(err)
	if !ok {
		t.Fatal("conditional replacement failed")
	}
	observed("a")
	read("a", 7, false)
	ok, err = m.RemoveMapping(ctx, "a", 0)
	check(err)
	if ok {
		t.Fatal("unexpected conditional removal")
	}
	read("a", 7, false)
	ok, err = writer.RemoveMapping(ctx, "a", 7)
	check(err)
	if !ok {
		t.Fatal("conditional removal failed")
	}
	observed("a")
	read("a", -1, false)
	put("a", 8)
	read("a", 8, false)
	if format == "pof" {
		// Only extraction processors are supported with POF. Even a
		// read-only processor fences its declared mutation scope.
		_, err = coherence.Invoke[string, int32, int32](ctx, m, "a", processors.ExtractWith(extractors.Identity[int32]()))
		check(err)
		read("a", 8, false)
		read("b", 2, true)
		check(coherence.InvokeAllFilterBlind(ctx, m, filters.Never(), processors.ExtractWith(extractors.Identity[int32]())))
	} else {
		_, err = coherence.Invoke[string, int32, any](ctx, m, "a", processors.ConditionalPut(filters.Always(), int32(9)))
		check(err)
		observed("a")
		read("a", 9, false)
		check(coherence.InvokeAllKeysBlind(ctx, sibling, []string{"a"}, processors.ConditionalRemove(filters.Always())))
		observed("a")
		read("a", -1, false)
		read("b", 2, true)

		// No result or event can tell the client which keys a filter covered.
		check(coherence.InvokeAllFilterBlind(ctx, m, filters.Never(), processors.ConditionalRemove(filters.Always())))
	}
	read("b", 2, false)
	// Request a full payload on the same subscription. The internal
	// listener must still evict instead of installing the new value.
	full := make(chan int32, 1)
	check(m.AddListener(ctx, coherence.NewMapListener[string, int32]().OnUpdated(func(e coherence.MapEvent[string, int32]) {
		v, err := e.NewValue()
		if err != nil || v == nil {
			full <- -1
			return
		}
		full <- *v
	})))
	put("b", 12)
	select {
	case v := <-full:
		if v != 12 {
			t.Fatal("missing full upgrade", v)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("missing full event")
	}
	read("b", 12, false)
	_, err = writer.PutWithExpiry(ctx, "ttl", 10, time.Second)
	check(err)
	observed("ttl")
	read("ttl", 10, false)
	observed("ttl")
	read("ttl", -1, false)
	truncated := make(chan struct{}, 1)
	m.AddLifecycleListener(coherence.NewMapLifecycleListener[string, int32]().OnTruncated(func(coherence.MapLifecycleEvent[string, int32]) { truncated <- struct{}{} }))
	check(writer.Truncate(ctx))
	select {
	case <-truncated:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	read("b", -1, false)
	put("b", 11)
	read("b", 11, false)
	destroyed := make(chan struct{}, 1)
	m.AddLifecycleListener(coherence.NewMapLifecycleListener[string, int32]().OnDestroyed(func(coherence.MapLifecycleEvent[string, int32]) { destroyed <- struct{}{} }))
	check(writer.Destroy(ctx))
	select {
	case <-destroyed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if stats.Size() != 0 || stats.SizeBytes() != 0 {
		t.Fatal("destroy retained entries", stats)
	}
}
