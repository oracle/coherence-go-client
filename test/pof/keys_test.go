/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

type compositeKey struct {
	Tenant string
	ID     int64
}

func writeComposite(w *pof.Writer, k compositeKey) {
	w.Write(0, k.Tenant)
	w.Write(1, k.ID)
}

func readComposite(r *pof.Reader) compositeKey {
	return compositeKey{pof.Read[string](r, 0), pof.Read[int64](r, 1)}
}

// The split-member runner relays each exchange to the Java storage member.
// Keep all four boxed key types in one cache and the Go Account unregistered.
func TestJavaKeyExchange(t *testing.T) {
	if os.Getenv("GO_POF_TEST_PEER") != "1" {
		t.Skip("run with interop.py and the shared Java fixture")
	}
	var registry pof.Registry
	if err := pof.Register(&registry, 10001, 0, writeComposite, readComposite); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s, err := coherence.NewSession(ctx, coherence.WithPlainText(), coherence.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")),
		coherence.WithFormat("pof"), coherence.WithPOFRegistry(&registry))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checkNegotiated(t, s, "pof")
	name := "pof-go-keys-" + uuid.NewString()
	cache, err := coherence.GetNamedCache[any, pof.RawValue](s, name)
	if err != nil {
		t.Fatal(err)
	}
	keys := map[string]any{"integer": int32(1), "long": int64(1), "boolean": true, "composite": compositeKey{"west", 9007199254740993}}
	codec := pof.NewKeySerializer[any](pof.NewCodec(&registry))
	java := func(kind, previous, op string) {
		t.Helper()
		fmt.Println("PEER exchange", name, kind, previous, op)
		var frame, partition, decoration string
		fields := []any{&frame, &partition, &decoration}
		var associated, explicit string
		if kind == "composite" && op == "42" {
			fields = append(fields, &associated, &explicit)
		}
		if _, err := fmt.Fscanln(os.Stdin, fields...); err != nil {
			t.Fatal(err)
		}
		if len(fields) > 3 {
			for _, routed := range []string{associated, explicit} {
				b, err := hex.DecodeString(routed)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := codec.Deserialize(b); !errors.Is(err, pof.ErrUnsupported) {
					t.Fatalf("accepted decorated response key %x: %v", b, err)
				}
				if _, err := cache.Get(ctx, b); !errors.Is(err, pof.ErrUnsupported) {
					t.Fatalf("accepted decorated request key %x: %v", b, err)
				}
			}
		}
		got, err := codec.Serialize(keys[kind])
		if err != nil || hex.EncodeToString(got) != frame {
			t.Fatalf("%s: %x, Java %s, %v", kind, got, frame, err)
		}
		t.Logf("%s %s %s %s", kind, frame, partition, decoration)
	}
	first, second := rawFixture(t, "account-v2"), rawFixture(t, "account-v2-after-v1-edit")
	want := make(map[any]pof.RawValue)
	var all []any
	for kind, key := range keys {
		java(kind, "-", "42")
		if kind == "integer" {
			checkWrongAccountRegistry(t, ctx, name)
		}
		if v, err := cache.Get(ctx, key); err != nil || v == nil || !bytes.Equal(v.Bytes(), first.Bytes()) {
			t.Fatalf("Java seed %s: %v, %v", kind, v, err)
		}
		if ok, err := cache.ReplaceMapping(ctx, key, first, second); err != nil || !ok {
			t.Fatalf("replace %s: %t %v", kind, ok, err)
		}
		java(kind, "43", "get")
		want[key] = first
		all = append(all, key)
	}
	if err := cache.PutAll(ctx, want); err != nil {
		t.Fatal(err)
	}
	if size, err := cache.Size(ctx); err != nil || int(size) != len(keys) {
		t.Fatalf("size %d: %v", size, err)
	}
	check := func(entries <-chan *coherence.StreamedEntry[any, pof.RawValue]) {
		t.Helper()
		seen := map[any]bool{}
		for e := range entries {
			expected, ok := want[e.Key]
			if e.Err != nil || !ok || seen[e.Key] || !bytes.Equal(expected.Bytes(), e.Value.Bytes()) {
				t.Fatalf("unexpected entry %+v", e)
			}
			seen[e.Key] = true
		}
		if len(seen) != len(want) {
			t.Fatalf("entries %v", seen)
		}
	}
	check(cache.GetAll(ctx, all))
	check(cache.EntrySet(ctx))
	got, err := coherence.ReconcileEntries(ctx, cache, filters.Always(), all)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("restricted query with four Java key types: %v, %v", got, err)
	}
	seen := map[any]bool{}
	for k := range cache.KeySet(ctx) {
		if _, ok := want[k.Key]; k.Err != nil || !ok || seen[k.Key] {
			t.Fatalf("unexpected paged key %+v", k)
		}
		seen[k.Key] = true
	}
	if len(seen) != len(keys) {
		t.Fatalf("paged keys %v", seen)
	}
	// Attach only after the initial exchange, so all four stable keys
	// are cold and no earlier writes can interfere with the hit counts.
	near, err := coherence.GetNamedMap[any, pof.RawValue](s, name, coherence.WithNearCache(&coherence.NearCacheOptions{
		InvalidationStrategy: coherence.ListenAllInvalidate, HighUnits: 4,
	}))
	if err != nil {
		t.Fatal(err)
	}
	check(near.GetAll(ctx, all))
	check(near.GetAll(ctx, all))
	if stats := near.GetNearCacheStats(); stats.Size() != 4 || stats.GetCacheHits() != 4 {
		t.Fatal("missing typed-key hits", stats)
	}
	checkKeyEvents(t, ctx, near, keys, java, first, second)
	near.Release()
	for kind, key := range keys {
		if ok, err := cache.RemoveMapping(ctx, key, second); err != nil || !ok {
			t.Fatalf("remove %s: %t %v", kind, ok, err)
		}
		java(kind, "-", "get")
		if old, err := cache.Put(ctx, key, first); err != nil || old != nil {
			t.Fatalf("insert %s: %v, %v", kind, old, err)
		}
		java(kind, "42", "remove")
		if ok, err := cache.ContainsKey(ctx, key); ok || err != nil {
			t.Fatalf("Java remove %s: %t %v", kind, ok, err)
		}
	}
	if err := cache.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
}

func checkKeyEvents(t *testing.T, ctx context.Context, cache coherence.NamedMap[any, pof.RawValue], keys map[string]any,
	java func(string, string, string), first, second pof.RawValue) {
	t.Helper()
	type update struct {
		kind  string
		event coherence.MapEvent[any, pof.RawValue]
	}
	events := make(chan update, len(keys)*2)
	listeners := map[string]coherence.MapListener[any, pof.RawValue]{}
	for kind, key := range keys {
		l := coherence.NewMapListener[any, pof.RawValue]().OnUpdated(func(e coherence.MapEvent[any, pof.RawValue]) { events <- update{kind, e} })
		if err := cache.AddKeyListener(ctx, l, key); err != nil {
			t.Fatal(err)
		}
		listeners[kind] = l
	}
	for kind, key := range keys {
		java(kind, "42", "43")
		select {
		case u := <-events:
			k, err := u.event.Key()
			if u.kind != kind || err != nil || k == nil || *k != key {
				t.Fatalf("wrong subscription %s for %s: %v %v", u.kind, kind, k, err)
			}
			if old, err := u.event.OldValue(); err != nil || old == nil || !bytes.Equal(old.Bytes(), first.Bytes()) {
				t.Fatalf("event old: %v %v", old, err)
			}
			if next, err := u.event.NewValue(); err != nil || next == nil || !bytes.Equal(next.Bytes(), second.Bytes()) {
				t.Fatalf("event new: %v %v", next, err)
			}
			stats := cache.GetNearCacheStats()
			if stats.Size() != len(keys)-1 {
				t.Fatal("expected eviction of only the Java update", kind, stats)
			}
			hits := stats.GetCacheHits()
			v, err := cache.Get(ctx, key)
			if err != nil || v == nil || !bytes.Equal(v.Bytes(), second.Bytes()) || stats.GetCacheHits() != hits {
				t.Fatalf("stale %s key after Java update: %v %v", kind, v, err)
			}
			if err := cache.RemoveKeyListener(ctx, listeners[kind], *k); err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatalf("%s event: %v", kind, ctx.Err())
		}
	}
}
