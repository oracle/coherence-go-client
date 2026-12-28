/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/test/internal/indexcheck"
)

// TestLiveOrderedIndexes requires a real storage member. QueryRecorder uses
// JSON on a separate session, even when the owner of the index uses POF.
func TestLiveOrderedIndexes(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	jsonSession := func() *coherence.Session {
		t.Helper()
		s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		checkNegotiated(t, s, "json")
		return s
	}
	observer := jsonSession()
	for _, s := range []*coherence.Session{jsonSession(), accountSession(t, ctx, address, 2)} {
		format := s.GetOptions().Format
		for _, store := range []string{"pof", "java"} {
			for _, handle := range []string{"map", "cache"} {
				for _, order := range []string{"natural", "safe"} {
					t.Run(format+"/"+store+"/"+handle+"/"+order, func(t *testing.T) {
						liveIndexCases(t, ctx, s, observer, store, handle, order)
					})
				}
			}
		}
	}
}

func liveIndexCases(t *testing.T, ctx context.Context, s, observer *coherence.Session, store, handle, order string) {
	name := store + "-index-" + uuid.NewString()
	var source parityMap
	var err error
	if handle == "map" {
		source, err = coherence.GetNamedMap[string, any](s, name)
	} else {
		source, err = coherence.GetNamedCache[string, any](s, name)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer source.Release()
	recorder, err := coherence.GetNamedMap[string, any](observer, name)
	if err != nil {
		t.Fatal(err)
	}
	defer recorder.Release()

	t.Run("identity", func(t *testing.T) {
		id := extractors.Identity[int32]()
		exerciseOrderedIndex(t, ctx, source, recorder, order, "", id, filters.Greater(id, 2),
			map[string]any{"a": int32(1), "b": int32(2), "c": int32(3), "d": int32(4), "e": int32(3)}, int32(5))
	})

	// Both formats must compare Java Longs, including in the JSON
	// observer. Values above the Integer range preserve that width.
	const target int64 = 1 << 32
	currency := "EUR"
	value := func(owner string, n int64) any {
		if s.GetOptions().Format == "pof" {
			return account{Owner: owner, Balance: n, Currency: &currency}
		}
		return map[string]any{"@class": "account", "owner": owner, "balance": n, "currency": currency}
	}
	rows := map[string]any{
		"a": value("Ada", target-1), "b": value("Bob", target+1),
		"c": value("Carl", target), "d": value("Drew", target), "e": value("Carl", target),
	}
	updated := value("Zoe", target)
	t.Run("balance", func(t *testing.T) {
		balance := extractors.Extract[int64]("balance")
		exerciseOrderedIndex(t, ctx, source, recorder, order, "balance", balance, filters.Equal(balance, target), rows, updated)
	})
	t.Run("owner", func(t *testing.T) {
		owner := extractors.Extract[string]("owner")
		exerciseOrderedIndex(t, ctx, source, recorder, order, "owner", owner, filters.Greater(owner, "Bob"), rows, updated)
	})
}

func exerciseOrderedIndex[E any](t *testing.T, ctx context.Context, source, recorder parityMap, order, property string, ex extractors.ValueExtractor[any, E], predicate filters.Filter, rows map[string]any, updated any) {
	t.Helper()
	replaceRows(t, ctx, source, rows)
	verify := func(phase string, state indexcheck.State, want ...string) {
		t.Helper()
		if err := indexcheck.Check(ctx, source, recorder, predicate, property, state, len(rows), want...); err != nil {
			t.Fatalf("%s: %v", phase, err)
		}
	}
	verify("before add", indexcheck.Absent, "c", "d", "e")
	var err error
	if order == "safe" {
		err = coherence.AddIndexWithComparator(ctx, source, ex, extractors.Safe[E](true))
	} else {
		err = coherence.AddIndex(ctx, source, ex, true)
	}
	if err != nil {
		t.Fatal(err)
	}
	verify("after add", indexcheck.Ordered, "c", "d", "e")
	if _, err = source.Put(ctx, "a", updated); err != nil {
		t.Fatal(err)
	}
	verify("after update", indexcheck.Ordered, "a", "c", "d", "e")
	if err = coherence.RemoveIndex(ctx, source, ex); err != nil {
		t.Fatal(err)
	}
	verify("after remove", indexcheck.Absent, "a", "c", "d", "e")
}
