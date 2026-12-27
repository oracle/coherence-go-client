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
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLiveNearPOF(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the isolated storage and proxy fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	registered := accountSession(t, ctx, address, 2)
	plain, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat("pof"))
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	checkNegotiated(t, plain, "pof")

	for _, store := range []string{"pof", "java"} {
		t.Run(store, func(t *testing.T) {
			name := store + "-near-" + uuid.NewString()
			writer, err := coherence.GetNamedMap[string, any](registered, name)
			if err != nil {
				t.Fatal(err)
			}
			// Seed before subscribing. A hit must decode with the same registry
			// as the miss, including when the value arrives through GetAll.
			currency := "EUR"
			if err = writer.PutAll(ctx, map[string]any{
				"a":    account{Owner: "Ada", Balance: 42, Currency: &currency},
				"null": nil, "zero": int32(0), "false": false, "empty": "",
			}); err != nil {
				t.Fatal(err)
			}
			opt := coherence.WithNearCache(&coherence.NearCacheOptions{
				HighUnits: 8, InvalidationStrategy: coherence.ListenAllInvalidate,
			})
			m, err := coherence.GetNamedCache[string, any](registered, name, opt)
			if err != nil {
				t.Fatal(err)
			}
			stats := m.GetNearCacheStats()
			for key, want := range map[string]any{"missing": "default", "null": nil} {
				v, err := m.GetOrDefault(ctx, key, "default")
				if err != nil || (want == nil && v != nil) || (want != nil && (v == nil || *v != want)) {
					t.Fatalf("GetOrDefault(%s) = %v, %v", key, v, err)
				}
			}
			if stats.Size() != 0 {
				t.Fatal("admitted missing or typed null", stats)
			}
			for range 2 {
				rows := map[string]any{}
				for row := range m.GetAll(ctx, []string{"a", "missing", "null", "zero", "false", "empty"}) {
					if row.Err != nil {
						t.Fatal(row.Err)
					}
					rows[row.Key] = row.Value
				}
				a, ok := rows["a"].(account)
				_, hasNull := rows["null"]
				if !ok || a.Currency == nil || *a.Currency != "EUR" || a.Balance != 42 || len(rows) != 5 ||
					!hasNull || rows["null"] != nil || rows["zero"] != int32(0) || rows["false"] != false || rows["empty"] != "" {
					t.Fatalf("GetAll values: %+v", rows)
				}
				*a.Currency = "mutated"
			}
			if stats.GetCacheHits() != 4 || stats.Size() != 4 {
				t.Fatal(stats)
			}

			// On a second session the Account is unknown. A full listener's
			// decoding error must not prevent eviction before its callback.
			untyped, err := coherence.GetNamedCache[string, any](plain, name, opt)
			if err != nil {
				t.Fatal(err)
			}
			updated := make(chan bool, 1)
			listener := coherence.NewMapListener[string, any]().OnUpdated(func(e coherence.MapEvent[string, any]) {
				_, decodeErr := e.NewValue()
				_, getErr := untyped.Get(ctx, "zero")
				updated <- errors.Is(decodeErr, pof.ErrUnsupported) && errors.Is(getErr, pof.ErrUnsupported) && untyped.GetNearCacheStats().Size() == 0
			})
			if err = untyped.AddListener(ctx, listener); err != nil {
				t.Fatal(err)
			}
			if v, err := untyped.Get(ctx, "zero"); err != nil || v == nil || *v != int32(0) || untyped.GetNearCacheStats().Size() != 1 {
				t.Fatal("cold zero", v, err)
			}
			if _, err = writer.Put(ctx, "zero", account{Owner: "Ada", Balance: 43, Currency: &currency}); err != nil {
				t.Fatal(err)
			}
			select {
			case ok := <-updated:
				if !ok {
					t.Fatal("unknown event value masked stale data or a schema error")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err = writer.Destroy(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("raw", func(t *testing.T) {
		name := "pof-near-" + uuid.NewString()
		writer, err := coherence.GetNamedMap[string, pof.RawValue](plain, name)
		if err != nil {
			t.Fatal(err)
		}
		unknown, err := pof.NewRawValue([]byte{0x15, 0x93, 0x9c, 1, 0, 0x40})
		if err != nil {
			t.Fatal(err)
		}
		values := map[string]pof.RawValue{"a": unknown, "b": rawFixture(t, "null")}
		if err = writer.PutAll(ctx, values); err != nil {
			t.Fatal(err)
		}
		// Two four-byte string keys, a six-byte portable root and 1564.
		m, err := coherence.GetNamedCache[string, pof.RawValue](plain, name, coherence.WithNearCache(&coherence.NearCacheOptions{
			InvalidationStrategy: coherence.ListenAllInvalidate, HighUnitsMemory: 16,
		}))
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			for key, want := range values {
				v, err := m.Get(ctx, key)
				if err != nil || v == nil || !bytes.Equal(v.Bytes(), want.Bytes()) {
					t.Fatalf("%s: %v %v", key, v, err)
				}
				v.Bytes()[0] = 0
			}
		}
		if stats := m.GetNearCacheStats(); stats.SizeBytes() != 16 || stats.GetCacheHits() != 2 {
			t.Fatal(stats)
		}
		if err = writer.Destroy(ctx); err != nil {
			t.Fatal(err)
		}
	})
}
