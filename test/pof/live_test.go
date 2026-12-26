/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"maps"
	"math"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// Use only an explicitly supplied test endpoint with the shared S2 mappings.
func TestLivePOF(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("set GO_POF_TEST_ADDRESS to the dedicated Java fixture address")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	// GetAll has no key ordering guarantee. Inject the mismatch by decode
	// position so that a valid entry always reaches the caller first.
	type account struct{ Balance int64 }
	var failOnRead atomic.Int32
	var registry pof.Registry
	err := pof.Register(&registry, 10002, 2, func(w *pof.Writer, a account) {
		w.Write(0, "Ada")
		w.Write(1, a.Balance)
		w.Write(2, "EUR")
	}, func(r *pof.Reader) account {
		if failOnRead.Add(-1) == 0 {
			_ = pof.Read[string](r, 1) // Java declares this property as Long.
			return account{}
		}
		return account{pof.Read[int64](r, 1)}
	})
	if err != nil {
		t.Fatal(err)
	}
	session, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithPOFRegistry(&registry))
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if session.GetProtocolVersion() != 1 || session.GetOptions().Format != "pof" {
		t.Fatalf("unexpected negotiation v%d, %q", session.GetProtocolVersion(), session.GetOptions().Format)
	}
	for _, storage := range []string{"pof", "java"} {
		t.Run(storage, func(t *testing.T) {
			prefix := storage + "-go-" + uuid.NewString()
			t.Logf("cache prefix=%s scope=%q protocol=v%d serializer=%s", prefix, session.GetOptions().Scope, session.GetProtocolVersion(), session.GetOptions().Format)
			checkValues(t, ctx, session, prefix+"-integer", int32(0), int32(math.MaxInt32), "", "NUL\x00 and 水 🌍")
			checkValues(t, ctx, session, prefix+"-long", int64(9007199254740993), int64(math.MinInt64), int64(math.MinInt64), int64(math.MaxInt64))
			checkValues(t, ctx, session, prefix+"-boolean", "a", "b", false, true)
			m, err := coherence.GetNamedCache[string, account](session, prefix+"-schema")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = m.Put(ctx, "a", account{42}); err != nil {
				t.Fatal(err)
			}
			failOnRead.Store(1)
			if _, err = m.Get(ctx, "a"); err == nil || !strings.Contains(err.Error(), "POF property 1") {
				t.Fatalf("expected schema mismatch, got %v", err)
			}
			// A failed decode must still consume the remaining responses. Otherwise
			// the shared receiver cannot dispatch the next request on this session.
			keys := []string{"a", "b", "c", "d", "e", "f"}
			accounts := make(map[string]account, len(keys))
			for i, key := range keys {
				accounts[key] = account{42 + int64(i)}
			}
			if err = m.PutAll(ctx, accounts); err != nil {
				t.Fatal(err)
			}
			failOnRead.Store(2)
			entries := m.GetAll(ctx, keys)
			first, ok := <-entries
			if !ok || first.Err != nil {
				t.Fatalf("expected a valid entry before the failure, got %v", first)
			}
			if want, found := accounts[first.Key]; !found || first.Value != want {
				t.Fatalf("unexpected first entry: %v", first)
			}
			if e, ok := <-entries; !ok || e.Err == nil || !strings.Contains(e.Err.Error(), "POF property 1") {
				t.Fatalf("expected bulk schema mismatch, got %v", e)
			}
			if _, ok := <-entries; ok {
				t.Fatal("expected end of stream after schema mismatch")
			}
			if size, err := m.Size(ctx); err != nil || int(size) != len(keys) {
				t.Fatalf("request after failed bulk decode: size %d, error %v", size, err)
			}
			if got, err := m.Get(ctx, "a"); err != nil || got == nil || *got != accounts["a"] {
				t.Fatalf("read after failed bulk decode: value %v, error %v", got, err)
			}
			if err = m.Destroy(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("unsupported", func(t *testing.T) {
		type unregistered struct{ ID int32 }
		m, err := coherence.GetNamedMap[unregistered, string](session, "pof-go-reject-"+uuid.NewString())
		if err != nil {
			t.Fatal(err)
		}
		key := unregistered{1}
		if _, err = m.Put(ctx, key, "value"); err == nil {
			t.Fatal("unregistered key was accepted")
		}
		entries := m.GetAll(ctx, []unregistered{key})
		if e, ok := <-entries; !ok || e.Err == nil {
			t.Fatal("expected serialization error")
		}
		if _, ok := <-entries; ok {
			t.Fatal("expected end of stream after serialization error")
		}
		if n, err := m.Size(ctx); err != nil || n != 0 {
			t.Fatalf("unexpected write: size %d, error %v", n, err)
		}
	})
}

func checkValues[K, V comparable](t *testing.T, ctx context.Context, session *coherence.Session, name string, a, b K, first, second V) {
	t.Helper()
	m, err := coherence.GetNamedMap[K, V](session, name)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := m.Get(ctx, a); err != nil || got != nil {
		t.Fatalf("absent get: %v, %v", got, err)
	}
	if old, err := m.Put(ctx, a, first); err != nil || old != nil {
		t.Fatalf("insert: %v, %v", old, err)
	}
	if old, err := m.Put(ctx, a, second); err != nil || old == nil || *old != first {
		t.Fatalf("expected previous value %v, got %v, %v", first, old, err)
	}
	if got, err := m.Get(ctx, a); err != nil || got == nil || *got != second {
		t.Fatalf("expected %v, got %v, %v", second, got, err)
	}
	if ok, err := m.ContainsKey(ctx, a); err != nil || !ok {
		t.Fatalf("missing key %v: %v", a, err)
	}
	want := map[K]V{a: first, b: second}
	if err := m.PutAll(ctx, want); err != nil {
		t.Fatal(err)
	}
	got := make(map[K]V)
	for e := range m.GetAll(ctx, []K{a, b}) {
		if e.Err != nil {
			t.Fatal(e.Err)
		}
		if _, ok := got[e.Key]; ok {
			t.Fatalf("duplicate key %v", e.Key)
		}
		got[e.Key] = e.Value
	}
	if !maps.Equal(want, got) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if old, err := m.Remove(ctx, b); err != nil || old == nil || *old != second {
		t.Fatalf("remove: %v, %v", old, err)
	}
	if err := m.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
}
