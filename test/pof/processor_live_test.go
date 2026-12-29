/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

type processorItem struct{ Score, Version int32 }

func processorRegistry(t *testing.T) *pof.Registry {
	t.Helper()
	reg := new(pof.Registry)
	err := pof.RegisterVersionable(reg, 10005, 0,
		func(w *pof.Writer, item processorItem) { w.Write(0, item.Score); w.Write(1, item.Version) },
		func(r *pof.Reader) processorItem { return processorItem{pof.Read[int32](r, 0), pof.Read[int32](r, 1)} })
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func TestLiveProcessors(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(),
		coherence.WithFormat("pof"), coherence.WithPOFRegistry(processorRegistry(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checkNegotiated(t, s, "pof")
	jsonSession, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText())
	if err != nil {
		t.Fatal(err)
	}
	defer jsonSession.Close()
	checkNegotiated(t, jsonSession, "json")
	for _, format := range []string{"pof", "json"} {
		session := s
		if format == "json" {
			session = jsonSession
		}
		for _, store := range []string{"pof", "java"} {
			t.Run("arithmetic/"+format+"/"+store, func(t *testing.T) { liveArithmetic(t, ctx, session, store) })
		}
	}
	for _, store := range []string{"pof", "java"} {
		t.Run(store, func(t *testing.T) { liveProcessors(t, ctx, s, store) })
	}
}

func liveProcessors(t *testing.T, ctx context.Context, s *coherence.Session, store string) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	name := store + "-processors-" + uuid.NewString()
	seed, err := coherence.GetNamedMap[any, any](s, name)
	check(err)
	a, b := int32(1), int64(1)
	keys := []any{a, b}
	check(seed.PutAll(ctx, map[any]any{a: int32(7), b: int32(9)}))
	opt := coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 8, InvalidationStrategy: coherence.ListenAllInvalidate})
	cache, err := coherence.GetNamedCache[any, any](s, name, opt)
	check(err)
	defer func() { check(cache.Destroy(ctx)) }()
	invoke := func(key any, proc p.Processor, want any) {
		t.Helper()
		got, err := coherence.Invoke[any, any, any](ctx, cache, key, proc)
		check(err)
		if want == nil && got == nil {
			return
		}
		if got == nil || !reflect.DeepEqual(*got, want) {
			t.Fatalf("invoke %T: got %#v, want %#v", proc, got, want)
		}
	}
	read := func(key, want any) {
		t.Helper()
		v, err := cache.Get(ctx, key)
		check(err)
		if v == nil || !reflect.DeepEqual(*v, want) {
			t.Fatalf("get %v (%T) = %v, want %v", key, key, v, want)
		}
	}
	bulk := func(proc p.Processor, want map[any]any) {
		t.Helper()
		checkProcessorRows(t, coherence.InvokeAllKeys[any, any, any](ctx, cache, keys, proc), want)
	}
	extract := func() p.Processor { return p.ExtractWith(extractors.Identity[any]()) }
	invoke(a, p.Nop(), true)
	invoke(a, p.Touch(), nil)
	invoke(a, p.Preload(), nil)
	invoke(a, extract().When(filters.Never()), nil)
	invoke(a, p.ConditionalPutReturning(filters.Never(), int32(0)), int32(7))
	invoke(a, p.ConditionalRemove(filters.Never(), true), int32(7))
	bulk(p.Touch(), map[any]any{a: nil, b: nil})
	bulk(p.Preload(), map[any]any{})
	bulk(p.Nop(), map[any]any{a: true, b: true})
	bulk(extract().When(filters.Never()), map[any]any{})
	read(a, int32(7))
	read(b, int32(9))
	stats := cache.GetNearCacheStats()
	if stats.Size() != 2 {
		t.Fatal("expected two residents", stats)
	}
	invoke(a, p.Increment("", int32(2), true), int32(7))
	if stats.Size() != 1 {
		t.Fatal("increment must evict only the Integer key", stats)
	}
	read(a, int32(9))
	invoke(a, p.Multiply("", int32(2)), int32(18))
	read(a, int32(18))
	invoke(a, extract().AndThen(p.ConditionalPut(filters.Always(), int32(6))).AndThen(extract()), pof.ResultArray{int32(18), nil, int32(6)})
	f := filters.Greater(extractors.Identity[int32](), 6)
	checkProcessorRows(t, coherence.InvokeAllFilter[any, any, any](ctx, cache, f, p.ConditionalRemove(filters.Never(), true)), map[any]any{b: int32(9)})
	bulk(p.ConditionalPutAll(filters.Always(), map[any]any{a: int32(2), b: int32(5)}), map[any]any{})
	read(a, int32(2))
	read(b, int32(5))
	bulk(p.Increment("", int32(1)).AndThen(extract()), map[any]any{a: pof.ResultArray{int32(3), int32(3)}, b: pof.ResultArray{int32(6), int32(6)}})
	read(a, int32(3))
	read(b, int32(6))
	invoke(a, p.ConditionalRemove(filters.Always(), true), nil)
	present, err := cache.ContainsKey(ctx, a)
	check(err)
	if present {
		t.Fatal("remove did not commit")
	}
	const large int64 = 1<<60 + 1
	_, err = cache.Put(ctx, "long", large)
	check(err)
	invoke("long", p.Increment("", int64(2)), large+2)
	read("long", large+2)

	if os.Getenv("GO_POF_TEST_PEER") == "1" {
		fmt.Println("PEER scores", name)
		var n int
		if _, err = fmt.Fscanln(os.Stdin, &n); err != nil || n != 1 {
			t.Fatalf("Java map setup: %d, %v", n, err)
		}
		invoke("map", p.Update("score", int32(0)), true)
		invoke("map", p.Increment("score", int32(2)), int32(2))
		invoke("map", p.Multiply("score", int32(3), true), int32(2))
		invoke("map", p.Update("nested.score", int32(12)), true)
		invoke("map", p.Extractor[int32]("score"), int32(6))
		invoke("map", p.Extractor[int32]("nested.score"), int32(12))
	}
	if store == "pof" {
		// Only the POF service has the test Versionable binding.
		invoke("x", p.VersionedPut(processorItem{7, 1}, true, true), nil)
		read("x", processorItem{7, 2})
		invoke("x", p.VersionedPut(processorItem{9, 1}, false, true), processorItem{7, 2})
		invoke("x", p.IncrementWith(p.PropertyManipulator{Name: "Score"}, int32(1)), int32(8))
		read("x", processorItem{8, 2})
		changes := map[string]processorItem{"x": {1, 1}, "y": {2, 0}}
		keys = []any{"x", "y"}
		bulk(p.VersionedPutAll(changes, true, true), map[any]any{"x": processorItem{8, 2}})
		read("x", processorItem{8, 2})
		read("y", processorItem{2, 1})
	}
}

func checkProcessorRows(t *testing.T, ch <-chan *coherence.StreamedEntry[any, any], want map[any]any) {
	t.Helper()
	got := map[any]any{}
	for row := range ch {
		if row.Err != nil {
			t.Fatal(row.Err)
		}
		if _, ok := got[row.Key]; ok {
			t.Fatalf("duplicate key %#v", row.Key)
		}
		got[row.Key] = row.Value
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func liveArithmetic(t *testing.T, ctx context.Context, session *coherence.Session, store string) {
	t.Helper()
	m, err := coherence.GetNamedMap[string, int32](session, store+"-counter-"+uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := m.Destroy(ctx); err != nil {
			t.Error(err)
		}
	}()
	if _, err = m.Put(ctx, "counter", 41); err != nil {
		t.Fatal(err)
	}
	check := func(proc p.Processor, returning, stored int32) {
		t.Helper()
		result, err := coherence.Invoke[string, int32, int32](ctx, m, "counter", proc)
		if err != nil {
			t.Fatal(err)
		}
		if result == nil || *result != returning {
			t.Fatalf("%T expected return %d, got %v", proc, returning, result)
		}
		value, err := m.Get(ctx, "counter")
		if err != nil {
			t.Fatal(err)
		}
		if value == nil || *value != stored {
			t.Fatalf("%T expected stored %d, got %v", proc, stored, value)
		}
	}
	check(p.Increment("", int32(1)), 42, 42)
	check(p.Increment("", int32(0)), 42, 42)
	check(p.Multiply("", int32(2), true), 42, 84)
	check(p.Increment("", int32(-2), true), 84, 82)
	check(p.Multiply("", int32(0)), 0, 0)
}
