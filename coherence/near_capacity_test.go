/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/oracle/coherence-go-client/v2/proto"
)

func TestNearCapacityRecency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := newLocalCache[int, string]("access", withLocalCacheHighUnits(2), withPruneFactor(1))
		cache.Put(1, "first")
		time.Sleep(900 * time.Millisecond)
		cache.Put(2, "second")
		time.Sleep(200 * time.Millisecond)
		if cache.Get(1) == nil {
			t.Fatal("first entry missing")
		}
		cache.Put(3, "third")
		if cache.Get(2) != nil || cache.Get(1) == nil || cache.Get(3) == nil {
			t.Fatal("eviction ignored the second boundary")
		}
		// All remaining accesses occur on the same clock tick.
		cache.Put(1, "replaced")
		if cache.GetCachePrunes() != 1 {
			t.Fatal("pruned on replacement")
		}
		cache.Put(4, "fourth")
		if cache.Get(3) != nil || cache.Size() != 2 {
			t.Fatal(cache)
		}
	})
}

func TestNearCapacityExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := newLocalCache[int, string]("expiry", withLocalCacheHighUnits(2))
		cache.PutWithExpiry(1, "first", time.Second)
		cache.PutWithExpiry(2, "second", 3*time.Second)
		time.Sleep(500 * time.Millisecond)
		for i := 0; i < 100; i++ {
			cache.PutWithExpiry(1, "refresh", time.Second)
			if len(cache.expiries) != 2 || cache.Size() != 2 {
				t.Fatal("obsolete deadline retained")
			}
		}
		time.Sleep(time.Second - time.Nanosecond)
		if v := cache.Get(1); v == nil || *v != "refresh" {
			t.Fatal("expired early")
		}
		time.Sleep(time.Nanosecond)
		cache.Put(3, "third")
		if cache.Get(1) != nil || cache.Get(2) == nil || cache.GetCacheEntriesExpired() != 1 || cache.GetCachePrunes() != 0 {
			t.Fatal("expired key displaced a live entry", cache)
		}
		time.Sleep(1500 * time.Millisecond)
		if cache.Size() != 1 || len(cache.expiries) != 0 || cache.GetCacheExpires() != 2 {
			t.Fatal(cache)
		}
		cache.ResetStats()
		if cache.GetCacheExpires() != 0 || cache.GetCacheEntriesExpired() != 0 {
			t.Fatal(cache)
		}
	})
}

func TestNearCapacityLimits(t *testing.T) {
	for _, mode := range []InvalidationStrategyType{ListenAll, ListenAllInvalidate} {
		for _, limit := range []int64{1, 2, 3} {
			c := newLocalCache[int, string]("tiny", withInvalidationStrategy(mode), withLocalCacheHighUnits(limit), withLocalCacheExpiry(time.Minute))
			for i := 0; i < 100; i++ {
				c.Put(i, "a")
				if int64(c.Size()) > limit || c.Get(i) == nil || len(c.expiries) != c.Size() || c.lru.Len() != c.Size() {
					t.Fatal(c)
				}
			}
		}
		small := []byte("123")
		unit := newLocalCache[int, []byte]("measure", withInvalidationStrategy(mode))
		unit.Put(1, small)
		charge := unit.SizeBytes()
		// Framed integer 1 uses two bytes and framed base64 "MTIz" seven.
		if mode == ListenAllInvalidate && charge != 9 {
			t.Fatalf("charge = %d", charge)
		}
		budget := 3 * charge
		cache := newLocalCache[int, []byte]("budget", withInvalidationStrategy(mode), withLocalCacheHighUnitsMemory(budget), withLocalCacheExpiry(time.Minute))
		for _, key := range []int{1, 2, 3, 1} {
			cache.Put(key, small)
			if cache.SizeBytes() > budget || cache.GetCachePrunes() != 0 {
				t.Fatal(cache)
			}
		}
		if cache.SizeBytes() != budget {
			t.Fatal(cache)
		}
		cache.Put(1, bytes.Repeat(small, 1000))
		if cache.Get(1) != nil || cache.Size() != 2 || cache.SizeBytes() != 2*charge || len(cache.expiries) != 2 || cache.GetCachePrunes() != 0 {
			t.Fatal("oversized replacement", cache)
		}
		// A single entry needs almost the entire budget, even though the
		// default prune target would only free a fraction.
		big := bytes.Repeat(small, int((budget-charge)/4)+1)
		cache.Put(1, big)
		if cache.Size() != 1 || cache.SizeBytes() > budget || cache.SizeBytes() <= charge || cache.GetCacheEntriesPruned() != 2 {
			t.Fatal("large admission", cache)
		}
		previous := cache.Put(1, small)
		if previous == nil || !bytes.Equal(*previous, big) || cache.SizeBytes() != charge {
			t.Fatal("smaller replacement", cache)
		}
		cache.ResetStats()
		if cache.Size() != 1 || cache.SizeBytes() != charge || cache.GetCachePuts() != 0 {
			t.Fatal("reset", cache)
		}
		for range 3 {
			cache.Clear()
			if cache.SizeBytes() != 0 || cache.Size() != 0 || len(cache.expiries) != 0 || cache.lru.Len() != 0 {
				t.Fatal("clear", cache)
			}
			cache.Put(1, small)
		}
	}
}

func TestNearCapacityConcurrentStats(t *testing.T) {
	cache := newLocalCache[int, string]("concurrent", withLocalCacheHighUnits(4), withLocalCacheExpiry(time.Millisecond))
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			for i := range 256 {
				cache.Put(i, "value")
				cache.registerHit()
				cache.registerMiss()
				cache.registerMissesNanos(1)
				if i%17 == 0 {
					cache.Clear()
				}
			}
		})
	}
	wg.Go(func() {
		for range 256 {
			cache.ResetStats()
		}
	})
	for range 256 {
		_ = cache.String()
		if rate := cache.GetHitRate(); rate < 0 || rate > 1 {
			t.Fatal(rate)
		}
	}
	wg.Wait()
	cache.Clear()
	if cache.SizeBytes() != 0 {
		t.Fatal(cache)
	}
}

func TestNearOwnership(t *testing.T) {
	for _, mode := range []InvalidationStrategyType{ListenAll, ListenAllInvalidate} {
		t.Run(getInvalidationStrategyString(mode), func(t *testing.T) {
			type scores = map[string][]int
			m := nearValueMap[scores](t, mode)
			bc := m.getBaseClient()
			rpc := &nearTestClient{NamedCacheServiceClient: bc.client, bulk: make(chan *nearTestRows), gets: make(chan chan *pb.OptionalValue)}
			bc.client = rpc
			frame := []byte("\x15{\"scores\":[42]}")
			ch := m.GetAll(t.Context(), []int{1})
			stream := receiveListener(t, rpc.bulk)
			stream.rows <- &pb.Entry{Key: []byte("\x151"), Value: frame}
			first := receiveListener(t, ch)
			if first == nil || first.Err != nil {
				t.Fatal(first)
			}
			first.Value["scores"][0] = 100 // before stream completion
			close(stream.rows)
			if receiveListener(t, ch) != nil {
				t.Fatal("extra entry")
			}
			check := func(key, want int) {
				t.Helper()
				before := m.GetNearCacheStats().GetCacheHits()
				v, err := m.Get(t.Context(), key)
				if err != nil || v == nil || (*v)["scores"][0] != want || m.GetNearCacheStats().GetCacheHits() != before+1 {
					t.Fatal(v, err)
				}
				(*v)["scores"][0] = 0
				delete(*v, "scores")
			}
			check(1, 42)
			done := runListenerOp(func() error {
				v, err := m.Get(t.Context(), 2)
				if err != nil || v == nil {
					return fmt.Errorf("missing Get: %v", err)
				}
				(*v)["scores"][0] = 101
				return nil
			})
			receiveListener(t, rpc.gets) <- &pb.OptionalValue{Present: true, Value: frame}
			requireListenerSuccess(t, done)
			clear(frame)
			rows := 0
			for row := range m.GetAll(t.Context(), []int{1, 2}) {
				if row.Err != nil || row.Value["scores"][0] != 42 {
					t.Fatal(row)
				}
				row.Value["scores"][0] = 102
				rows++
			}
			if rows != 2 {
				t.Fatalf("got %d rows", rows)
			}
			check(1, 42)
			check(2, 42)
			if mode == ListenAll {
				key := 1
				newFrame := []byte("\x15{\"scores\":[43]}")
				event := &mapEvent[int, scores]{source: m, eventType: EntryUpdated, key: &key, newValueBytes: &newFrame}
				if err := processNearCacheEvent(bc.nearCache, event); err != nil {
					t.Fatal(err)
				}
				(*event.newValue)["scores"][0] = 103
				clear(newFrame)
				check(1, 43)
			}
		})
	}
}

func TestNearOwnershipLocal(t *testing.T) {
	type account struct{ Balance *int }
	cache := newLocalCache[int, account]("pointer")
	amount := 10
	cache.Put(1, account{Balance: &amount})
	amount++
	v := cache.Get(1)
	if v == nil || *v.Balance != 10 {
		t.Fatal("retained input pointer")
	}
	*v.Balance = 12
	if got := cache.GetAll([]int{1})[1]; got == nil || *got.Balance != 10 {
		t.Fatal("exposed nested pointer")
	}
	scalar := newLocalCache[int, int]("scalar")
	scalar.Put(1, 7)
	*scalar.Get(1) = 8
	if *scalar.Get(1) != 7 {
		t.Fatal("exposed pointer to inline data")
	}
}
