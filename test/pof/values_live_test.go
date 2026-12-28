/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLiveValueTypes(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s := accountSession(t, ctx, address, 2)
	for _, store := range []string{"pof", "java"} {
		t.Run(store+"/encoded", func(t *testing.T) { checkEncodedNear(t, address, store) })
		t.Run(store+"/widths", func(t *testing.T) {
			name := store + "-widths-" + uuid.NewString()
			m, err := coherence.GetNamedMap[any, any](s, name)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := m.Destroy(ctx); err != nil {
					t.Error(err)
				}
			}()
			keys := []any{int32(1), int64(1), true, int16(1), pof.Octet(1), float32(1), float64(1)}
			values := make(map[any]any)
			for _, k := range keys {
				values[k] = k
			}
			if err := m.PutAll(ctx, values); err != nil {
				t.Fatal(err)
			}
			rows := make(map[any]any)
			for row := range m.GetAll(ctx, keys) {
				if row.Err != nil {
					t.Fatal(row.Err)
				}
				rows[row.Key] = row.Value
			}
			if !reflect.DeepEqual(rows, values) {
				t.Fatalf("bulk read changed boxed widths: %#v", rows)
			}

			// Share the cache name across a typed map and an encoded cache.
			raw, err := coherence.GetNamedCache[any, pof.RawValue](s, name, coherence.WithNearCache(&coherence.NearCacheOptions{
				HighUnits: 7, InvalidationStrategy: coherence.ListenAllInvalidate,
			}))
			if err != nil {
				t.Fatal(err)
			}
			stats := raw.GetNearCacheStats()
			seen := map[any]bool{}
			for row := range raw.GetAll(ctx, append(keys, "missing")) {
				if row.Err != nil {
					t.Fatal(row.Err)
				}
				v, err := pof.Decode(row.Value)
				if err != nil || seen[row.Key] || values[row.Key] != v || v == nil {
					t.Fatalf("raw row: %#v, %v", row, err)
				}
				seen[row.Key] = true
				clear(row.Value.Bytes())
			}
			if len(seen) != len(keys) {
				t.Fatalf("raw keys: %#v", seen)
			}
			for i, k := range keys {
				want, err := pof.Encode(k)
				if err != nil {
					t.Fatal(err)
				}
				got, err := raw.Get(ctx, k)
				if err != nil || got == nil || !bytes.Equal(got.Bytes(), want.Bytes()) {
					t.Fatalf("raw %T: %v, %v", k, got, err)
				}
				if ok, err := raw.ContainsEntry(ctx, k, want); err != nil || !ok {
					t.Fatalf("raw membership %T: %v, %v", k, ok, err)
				}
				checkEntry(t, ctx, m, k, k, true)
				checkEntry(t, ctx, m, k, keys[(i+1)%len(keys)], false)
				var matching []any
				for row := range m.KeySetFilter(ctx, filters.Equal(extractors.Identity[any](), k)) {
					if row.Err != nil {
						t.Fatal(row.Err)
					}
					matching = append(matching, row.Key)
				}
				if len(matching) != 1 || matching[0] != k {
					t.Fatalf("filter %T matched %#v", k, matching)
				}
			}
			if stats.GetCacheHits() != 7 || stats.Size() != 7 {
				t.Fatal(stats)
			}
			if _, err := m.Put(ctx, int64(1), false); err != nil {
				t.Fatal(err)
			}
			if stats.Size() != 6 {
				t.Fatalf("wrong invalidation scope: %v", stats)
			}
			checkEntry(t, ctx, m, int64(1), false, true)
			checkEntry(t, ctx, m, int64(1), int64(1), false)
			got, err := raw.Get(ctx, int64(1))
			if err != nil || got == nil || !bytes.Equal(got.Bytes(), []byte{0x15, 0x4a, 0}) {
				t.Fatalf("stale raw value: %v %v", got, err)
			}
			raw.Release()
			list := []any{int16(-3), pof.Octet(255), float32(.1), float64(2), int64(1<<53 + 1), []int32{0, -1, 2}, pof.Binary{7}, []byte{7}}
			entries := pof.Map{{Key: int32(1), Value: int64(2)}, {Key: int64(1), Value: int32(3)}}
			for _, value := range []any{list, entries} {
				if _, err := m.Put(ctx, "nested", value); err != nil {
					t.Fatal(err)
				}
				v, err := m.Get(ctx, "nested")
				if err != nil || v == nil || !reflect.DeepEqual(*v, value) {
					t.Fatalf("nested value: %#v, %v", v, err)
				}
			}
		})
		for _, format := range []string{"json", "pof"} {
			t.Run(store+"/"+format, func(t *testing.T) {
				session := s
				if format == "json" {
					var err error
					session, err = coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText())
					if err != nil {
						t.Fatal(err)
					}
					defer session.Close()
					checkNegotiated(t, session, "json")
				}
				m, err := coherence.GetNamedCache[any, any](session, store+"-membership-"+uuid.NewString())
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := m.Destroy(ctx); err != nil {
						t.Error(err)
					}
				}()
				checkEntry(t, ctx, m, "missing", nil, false)
				for k, v := range map[string]any{"null": nil, "flag": false, "zero": int32(0)} {
					if _, err := m.Put(ctx, k, v); err != nil {
						t.Fatal(err)
					}
					checkEntry(t, ctx, m, k, v, true)
					checkEntry(t, ctx, m, k, true, false)
				}
				if format == "pof" {
					currency := "EUR"
					a := account{Owner: "Ada", Balance: 42, Currency: &currency}
					if _, err := m.Put(ctx, "a", a); err != nil {
						t.Fatal(err)
					}
					checkEntry(t, ctx, m, "a", a, true)
					a.Balance++
					checkEntry(t, ctx, m, "a", a, false)
				}
			})
		}
	}
}

func checkEntry(t *testing.T, ctx context.Context, m coherence.NamedMap[any, any], key, value any, want bool) {
	t.Helper()
	if got, err := m.ContainsEntry(ctx, key, value); err != nil || got != want {
		t.Fatalf("ContainsEntry(%T %v, %T %v) = %v, %v, want %v", key, key, value, value, got, err, want)
	}
}

// Hold the actual listener event so the resident frame is provably stale
// while ContainsEntry checks the authoritative server mapping.
func checkEncodedNear(t *testing.T, address, store string) {
	ctx, b, _, m, peer := nearSessions[pof.RawValue](t, address, store, "cache", "pof", coherence.ListenAllInvalidate)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	initial := rawFixture(t, "account-v2")
	if store == "pof" {
		var err error
		initial, err = pof.Encode(pof.UserType{TypeID: 10003})
		check(err)
	}
	null := rawFixture(t, "null")
	updated, err := pof.Encode("updated")
	check(err)
	events := make(chan struct{}, 4)
	listener := coherence.NewMapListener[string, pof.RawValue]().OnAny(func(coherence.MapEvent[string, pof.RawValue]) { events <- struct{}{} })
	check(m.AddListenerLite(ctx, listener))
	observed := func() {
		t.Helper()
		select {
		case <-events:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	check(peer.PutAll(ctx, map[string]pof.RawValue{"a": initial, "b": null}))
	observed()
	observed()
	stats := m.GetNearCacheStats()
	for range 2 {
		rows := map[string]pof.RawValue{}
		for row := range m.GetAll(ctx, []string{"a", "b", "missing"}) {
			check(row.Err)
			rows[row.Key] = row.Value
		}
		if !reflect.DeepEqual(rows, map[string]pof.RawValue{"a": initial, "b": null}) {
			t.Fatalf("missing, null or opaque mapping changed: %#v", rows)
		}
		clear(rows["a"].Bytes())
	}
	if stats.Size() != 2 || stats.GetCacheHits() != 2 {
		t.Fatal(stats)
	}
	held := make(chan func() error, 1)
	b.event <- held
	_, err = peer.Put(ctx, "a", updated)
	check(err)
	select {
	case release := <-held:
		for _, tc := range []struct {
			key   string
			value pof.RawValue
			want  bool
		}{
			{"a", initial, false}, {"a", updated, true}, {"b", null, true}, {"missing", null, false},
		} {
			ok, err := m.ContainsEntry(ctx, tc.key, tc.value)
			check(err)
			if ok != tc.want {
				t.Fatalf("stale ContainsEntry(%q) = %v", tc.key, ok)
			}
		}
		if stats.Size() != 2 || stats.GetCacheHits() != 2 {
			t.Fatal("membership changed the front", stats)
		}
		check(release())
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	observed()
	if stats.Size() != 1 {
		t.Fatal(stats)
	}
	before := b.opened.Load()
	b.generation.Add(1)
	_, err = peer.Put(ctx, "b", updated)
	check(err)
	deadline := time.Now().Add(6 * time.Second)
	for b.opened.Load() == before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if b.opened.Load() == before || stats.Size() != 0 {
		t.Fatalf("stale front after stream loss: %v", stats)
	}
	marker := coherence.NewMapListener[string, pof.RawValue]()
	for {
		err = m.AddKeyListener(ctx, marker, "barrier")
		if !errors.Is(err, coherence.ErrListenerUnavailable) || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	check(err)
	check(m.RemoveKeyListener(ctx, marker, "barrier"))
	got, err := m.Get(ctx, "b")
	check(err)
	if got == nil || !bytes.Equal(got.Bytes(), updated.Bytes()) || stats.Size() != 1 {
		t.Fatal("recovered frame", got, stats)
	}
	truncated := make(chan struct{}, 1)
	m.AddLifecycleListener(coherence.NewMapLifecycleListener[string, pof.RawValue]().OnTruncated(func(coherence.MapLifecycleEvent[string, pof.RawValue]) { truncated <- struct{}{} }))
	check(peer.Truncate(ctx))
	select {
	case <-truncated:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if stats.Size() != 0 || stats.SizeBytes() != 0 {
		t.Fatal("frames retained after truncate", stats)
	}
	check(peer.Destroy(ctx))
}
