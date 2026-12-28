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
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/test/internal/indexcheck"
)

func TestLiveOrderedIndexes(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	runIndexes(t, address, false)
}

// TestBalancedIndexes starts only after both storage members have agreed on
// ownership. The launcher supplies five keys per primary owner for each store.
func TestBalancedIndexes(t *testing.T) {
	address := os.Getenv("GO_INDEX_BALANCED")
	if address == "" {
		t.Skip("requires interop.py --balanced-only")
	}
	runIndexes(t, address, true)
}

type indexCase struct {
	client, observer     *coherence.Session
	store, handle, order string
	owners               [][5]string
}

func runIndexes(t *testing.T, address string, balanced bool) {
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
			owners := [][5]string{{"a", "b", "c", "d", "e"}}
			orders := []string{"natural", "safe"}
			if balanced {
				keys := strings.Fields(os.Getenv("GO_INDEX_KEYS_" + strings.ToUpper(store)))
				if len(keys) != 10 {
					t.Fatalf("expected ten primary keys for %s, got %v", store, keys)
				}
				owners = [][5]string{[5]string(keys[:5]), [5]string(keys[5:])}
				orders = append(orders, "unordered")
			}
			for _, handle := range []string{"map", "cache"} {
				for _, order := range orders {
					t.Run(format+"/"+store+"/"+handle+"/"+order, func(t *testing.T) {
						c := indexCase{s, observer, store, handle, order, owners}
						c.run(t, ctx)
					})
				}
			}
		}
	}
}

func (c indexCase) run(t *testing.T, ctx context.Context) {
	// Unordered equality still narrows the key set. Reserve range checks
	// for the two ordered configurations.
	if c.order != "unordered" {
		t.Run("identity", func(t *testing.T) {
			id := extractors.Identity[int32]()
			exerciseIndex(t, ctx, c, "", id, filters.Greater(id, 2),
				[5]any{int32(1), int32(2), int32(3), int32(4), int32(3)}, int32(5))
		})
	}

	// Both formats must compare Java Longs, including in the JSON
	// observer. Values above the Integer range preserve that width.
	const target int64 = 1 << 32
	currency := "EUR"
	value := func(owner string, n int64) any {
		if c.client.GetOptions().Format == "pof" {
			return account{Owner: owner, Balance: n, Currency: &currency}
		}
		return map[string]any{"@class": "account", "owner": owner, "balance": n, "currency": currency}
	}
	rows := [5]any{
		value("Ada", target-1), value("Bob", target+1),
		value("Carl", target), value("Drew", target), value("Carl", target),
	}
	updated := value("Zoe", target)
	t.Run("balance", func(t *testing.T) {
		balance := extractors.Extract[int64]("balance")
		exerciseIndex(t, ctx, c, "balance", balance, filters.Equal(balance, target), rows, updated)
	})
	if c.order != "unordered" {
		t.Run("owner", func(t *testing.T) {
			owner := extractors.Extract[string]("owner")
			exerciseIndex(t, ctx, c, "owner", owner, filters.Greater(owner, "Bob"), rows, updated)
		})
	}
}

func exerciseIndex[E any](t *testing.T, ctx context.Context, c indexCase, property string, ex extractors.ValueExtractor[any, E], predicate filters.Filter, values [5]any, updated any) {
	t.Helper()
	name := c.store + "-index-" + uuid.NewString()
	var source parityMap
	var err error
	if c.handle == "map" {
		source, err = coherence.GetNamedMap[string, any](c.client, name)
	} else {
		source, err = coherence.GetNamedCache[string, any](c.client, name)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer source.Release()
	recorder, err := coherence.GetNamedMap[string, any](c.observer, name)
	if err != nil {
		t.Fatal(err)
	}
	defer recorder.Release()

	rows := make(map[string]any)
	var want []string
	for _, group := range c.owners {
		for i, k := range group {
			rows[k] = values[i]
		}
		want = append(want, group[2:]...)
	}
	if err = source.PutAll(ctx, rows); err != nil {
		t.Fatal(err)
	}
	if len(c.owners) == 2 {
		// Both Java members must independently find exactly their own
		// five primary keys before we ask the recorder about the index.
		fmt.Println("PEER local", name)
		var reply string
		if _, err = fmt.Fscanln(os.Stdin, &reply); err != nil || reply != "verified" {
			t.Fatalf("primary key check: %q, %v", reply, err)
		}
		if n, err := source.Size(ctx); err != nil || n != 10 {
			t.Fatalf("expected ten entries, got %d: %v", n, err)
		}
	}
	verify := func(phase string, state indexcheck.State) {
		t.Helper()
		if err := indexcheck.Check(ctx, source, recorder, predicate, property, state, len(rows), want...); err != nil {
			t.Fatalf("%s: %v", phase, err)
		}
	}
	verify("before add", indexcheck.Absent)
	state := indexcheck.Ordered
	switch c.order {
	case "safe":
		err = coherence.AddIndexWithComparator(ctx, source, ex, extractors.Safe[E](true))
	case "natural":
		err = coherence.AddIndex(ctx, source, ex, true)
	case "unordered":
		err = coherence.AddIndex(ctx, source, ex, false)
		state = indexcheck.Unordered
	default:
		t.Fatalf("unknown order %q", c.order)
	}
	if err != nil {
		t.Fatal(err)
	}
	verify("after add", state)
	for _, group := range c.owners {
		if _, err = source.Put(ctx, group[0], updated); err != nil {
			t.Fatal(err)
		}
		want = append(want, group[0])
		verify("after update "+group[0], state)
	}
	if err = coherence.RemoveIndex(ctx, source, ex); err != nil {
		t.Fatal(err)
	}
	verify("after remove", indexcheck.Absent)
}
