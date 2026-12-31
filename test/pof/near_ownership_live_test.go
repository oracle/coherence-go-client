/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"os"
	"slices"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
)

func TestLiveNearOwnership(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the isolated storage and proxy fixture")
	}
	for _, store := range []string{"pof", "java"} {
		t.Run(store+"/pof-refresh", func(t *testing.T) {
			liveNearOwnership[int32](t, address, store, "pof", coherence.ListenAll)
		})
		t.Run(store+"/pof-invalidate", func(t *testing.T) {
			liveNearOwnership[int32](t, address, store, "pof", coherence.ListenAllInvalidate)
		})
		for name, mode := range map[string]coherence.InvalidationStrategyType{"update": coherence.ListenAll, "invalidate": coherence.ListenAllInvalidate} {
			t.Run(store+"/"+name, func(t *testing.T) {
				// JSON encodes []byte as base64. The S2 POF store returns
				// Java ListView for JSON arrays, which has no JSON alias.
				if store == "pof" {
					liveNearOwnership[byte](t, address, store, "json", mode)
				} else {
					liveNearOwnership[int32](t, address, store, "json", mode)
				}
			})
		}
	}
}

func liveNearOwnership[E byte | int32](t *testing.T, address, store, format string, mode coherence.InvalidationStrategyType) {
	ctx, _, _, cache, writer := nearSessions[[]E](t, address, store, "cache", format, mode)
	stats := cache.GetNearCacheStats()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	events := make(chan []E, 2)
	check(cache.AddListener(ctx, coherence.NewMapListener[string, []E]().OnAny(func(e coherence.MapEvent[string, []E]) {
		v, err := e.NewValue()
		if err != nil || v == nil {
			events <- nil
			return
		}
		events <- *v
	})))
	observed := func(want E) {
		t.Helper()
		select {
		case event := <-events:
			if !slices.Equal(event, []E{want, 2}) {
				t.Fatalf("event = %v", event)
			}
			event[0] = 90
		case <-time.After(5 * time.Second):
			t.Fatal("missing event")
		}
	}
	read := func(want E, hit bool) {
		t.Helper()
		before := stats.GetCacheHits()
		v, err := cache.Get(ctx, "a")
		check(err)
		if v == nil || !slices.Equal(*v, []E{want, 2}) || (stats.GetCacheHits() > before) != hit {
			t.Fatalf("Get = %v, expected [%d 2], hit %v, stats %v", v, want, hit, stats)
		}
		(*v)[0] = 91
	}
	_, err := writer.Put(ctx, "a", []E{1, 2})
	check(err)
	observed(1)
	read(1, false)
	read(1, true)
	before := stats.GetCacheHits()
	for row := range cache.GetAll(ctx, []string{"a"}) {
		check(row.Err)
		if !slices.Equal(row.Value, []E{1, 2}) {
			t.Fatal(row)
		}
		row.Value[0] = 92
	}
	if stats.GetCacheHits() != before+1 {
		t.Fatal("bulk read missed")
	}
	read(1, true)

	_, err = writer.Put(ctx, "a", []E{3, 2})
	check(err)
	observed(3)
	read(3, mode == coherence.ListenAll)
	read(3, true)
	local := []E{4, 2}
	check(cache.PutAll(ctx, map[string][]E{"a": local}))
	local[0] = 93
	observed(4)
	// Local writes fence every near strategy through completion. Refill
	// from storage before asserting detached ownership of the cached value.
	read(4, false)
	read(4, true)
}
