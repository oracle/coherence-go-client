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
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveControls(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("set GO_POF_TEST_ADDRESS to the isolated conversion fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s := accountSession(t, ctx, address, 2)
	for _, storage := range []string{"pof", "java"} {
		t.Run(storage, func(t *testing.T) {
			cache, err := coherence.GetNamedCache[string, account](s, storage+"-controls-"+uuid.NewString())
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := cache.Destroy(ctx); err != nil {
					t.Error(err)
				}
			}()
			currency := "EUR"
			entries := map[string]account{}
			for i, n := range []int64{75, 44, 67, 52, 48, 80, 99, 61} {
				entries[strconv.Itoa(i)] = account{Owner: "Ada", Balance: n, Currency: &currency}
			}
			if err := cache.PutAll(ctx, entries); err != nil {
				t.Fatal(err)
			}
			t.Run("index", func(t *testing.T) { checkIndex(t, ctx, cache) })
			t.Run("count", func(t *testing.T) {
				total, err := coherence.Aggregate(ctx, cache, aggregators.Count())
				if err != nil || total == nil || *total != 8 {
					t.Fatalf("count all: %v %v", total, err)
				}
				n, err := coherence.AggregateFilter(ctx, cache, filters.Greater(extractors.Extract[int64]("balance"), 60), aggregators.Count())
				if err != nil || n == nil || *n != 5 {
					t.Fatalf("count matching: %v %v", n, err)
				}
			})
			t.Run("extract", func(t *testing.T) {
				proc := processors.Extractor[int64]("balance")
				// A wrong result width must fail without stranding the remaining
				// responses on the multiplexed stream.
				bad := coherence.InvokeAll[string, account, int32](ctx, cache, proc)
				if e := <-bad; e == nil || e.Err == nil {
					t.Fatalf("expected an Integer/Long mismatch, got %+v", e)
				}
				if _, open := <-bad; open {
					t.Fatal("result stream continued after schema failure")
				}
				value, err := coherence.Invoke[string, account, int64](ctx, cache, "0", proc)
				if err != nil || value == nil || *value != 75 {
					t.Fatalf("extract: %v %v", value, err)
				}
				got := map[string]int64{}
				pred := filters.Greater(extractors.Extract[int64]("balance"), 75)
				for e := range coherence.InvokeAllFilter[string, account, int64](ctx, cache, pred, proc) {
					if e.Err != nil {
						t.Fatal(e.Err)
					}
					got[e.Key] = e.Value
				}
				if !maps.Equal(got, map[string]int64{"5": 80, "6": 99}) {
					t.Fatalf("extract matching: %v", got)
				}
			})
			t.Run("sorted", func(t *testing.T) {
				// oracle/coherence#228 affects v0 and matching POF storage on v1.
				if os.Getenv("GO_POF_TEST_SORTED") != "1" && !(storage == "java" && s.GetProtocolVersion() > 0) {
					t.Skip("set GO_POF_TEST_SORTED=1 on a proxy with the sorting fix")
				}
				order := []int64{44, 48, 52, 61, 67, 75, 80, 99}
				for _, asc := range []bool{true, false} {
					cmp := extractors.ExtractorComparator(extractors.Extract[int64]("balance"), asc)
					var got []int64
					for e := range coherence.EntrySetFilterWithComparator(ctx, cache, filters.Always(), cmp) {
						if e.Err != nil {
							t.Fatal(e.Err)
						}
						got = append(got, e.Value.Balance)
					}
					if !slices.Equal(order, got) {
						t.Fatalf("sorted entries %v want %v", got, order)
					}
					slices.Reverse(order)
				}
			})
			t.Run("default-listener", func(t *testing.T) {
				events := make(chan coherence.MapEvent[string, account], 1)
				l := coherence.NewMapListener[string, account]().OnInserted(func(e coherence.MapEvent[string, account]) { events <- e })
				if err := cache.AddListener(ctx, l); err != nil {
					t.Fatal(err)
				}
				if _, err := cache.Put(ctx, "new", entries["0"]); err != nil {
					t.Fatal(err)
				}
				select {
				case e := <-events:
					key, err := e.Key()
					if err != nil || key == nil || *key != "new" {
						t.Fatalf("key: %v %v", key, err)
					}
					v, err := e.NewValue()
					if err != nil || v == nil || v.Balance != 75 {
						t.Fatalf("value: %v %v", v, err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if err := cache.RemoveListener(ctx, l); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func checkIndex(t *testing.T, ctx context.Context, cache coherence.NamedCache[string, account]) {
	balance := extractors.Extract[int64]("balance")
	if err := coherence.AddIndex(ctx, cache, balance, true); err != nil {
		t.Fatal(err)
	}
	pred := filters.Equal(balance, 67)
	var keys []string
	for k := range cache.KeySetFilter(ctx, pred) {
		if k.Err != nil {
			t.Fatal(k.Err)
		}
		keys = append(keys, k.Key)
	}
	if !slices.Equal(keys, []string{"2"}) {
		t.Fatalf("indexed keys: %v", keys)
	}
	var values []int64
	for v := range cache.ValuesFilter(ctx, pred) {
		if v.Err != nil {
			t.Fatal(v.Err)
		}
		values = append(values, v.Value.Balance)
	}
	if !slices.Equal(values, []int64{67}) {
		t.Fatalf("indexed values: %v", values)
	}
	if err := coherence.RemoveIndex(ctx, cache, balance); err != nil {
		t.Fatal(err)
	}
}
