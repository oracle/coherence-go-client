/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"testing"
	"testing/synctest"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func pofRefreshCache[V any](codec *pof.Codec, opt NearCacheOptions) *localCacheImpl[string, V] {
	bc := baseClient[string, V]{format: "pof", keySerializer: pof.NewKeySerializer[string](codec), valueSerializer: pof.NewSerializer[V](codec)}
	bc.initNearCache(&opt)
	return bc.nearCache
}

func pofChange[V any](cache *localCacheImpl[string, V], frame []byte) error {
	key := "a"
	wire := []byte{0x15, 0x4e, 1, 'a'}
	return processNearCacheEvent(cache, &mapEvent[string, V]{key: &key, keyBytes: &wire, newValueBytes: &frame, eventType: EntryUpdated})
}

func TestPOFRefreshOwnership(t *testing.T) {
	type item struct{ Name string }
	reg := new(pof.Registry)
	reads := 0
	if err := pof.Register(reg, 10007, 0, func(w *pof.Writer, v item) { w.Write(0, v.Name) }, func(r *pof.Reader) item {
		reads++
		return item{pof.Read[string](r, 0)}
	}); err != nil {
		t.Fatal(err)
	}
	cache := pofRefreshCache[item](pof.NewCodec(reg), NearCacheOptions{HighUnits: 1})
	cache.Put("a", item{"old"})
	frame, err := cache.valueSerializer.Serialize(item{"new"})
	if err != nil {
		t.Fatal(err)
	}
	if err = pofChange(cache, frame); err != nil {
		t.Fatal(err)
	}
	clear(frame)
	if reads != 0 {
		t.Fatal("application reader ran during event dispatch")
	}
	if v := cache.Get("a"); v == nil || v.Name != "new" || reads != 1 {
		t.Fatal(v, reads)
	}
	// Structurally valid but incompatible value. The hit path must
	// discard this entry and allow the authoritative read to report it.
	if err = pofChange(cache, []byte{0x15, 0x41, 0x01}); err != nil {
		t.Fatal(err)
	}
	if cache.Get("a") != nil || cache.Size() != 0 {
		t.Fatal("type mismatch retained a resident")
	}
}

func TestPOFRefreshAdmission(t *testing.T) {
	cache := pofRefreshCache[int32](nil, NearCacheOptions{HighUnitsMemory: 7})
	frame := []byte{0x15, 0x41, 12}
	cache.fills["a"] = &nearFill[int32]{}
	if err := pofChange(cache, frame); err != nil || cache.Size() != 0 || len(cache.fills) != 0 {
		t.Fatal("event admitted a cold key or retained its fill", err)
	}
	for _, bad := range [][]byte{nil, {0x15, 0x64}, {0x15, 0x41}, {0x15, 0x41, 0x80, 1}} {
		cache.Put("a", 11)
		if cache.SizeBytes() != 7 {
			t.Fatal(cache)
		}
		err := pofChange(cache, bad)
		if (err != nil) != bytes.Equal(bad, []byte{0x15, 0x41}) || cache.Size() != 0 {
			t.Fatalf("bad replacement %x: %v %v", bad, err, cache)
		}
	}
	cache.Put("a", 11)
	key := "a"
	wire := []byte{0x15, 0x4e, 1, 'a'}
	if err := processNearCacheEvent(cache, &mapEvent[string, int32]{key: &key, keyBytes: &wire, newValueBytes: &frame, eventType: EntryUpdated, transformed: true}); err != nil || cache.Size() != 0 {
		t.Fatal("accepted a projection as an original value", err)
	}
	cache.Put("a", 11)
	wire = []byte{0x15, 0x41, 0x01}
	if err := processNearCacheEvent(cache, &mapEvent[string, int32]{key: nil, keyBytes: &wire, eventType: EntryDeleted, source: &NamedMapClient[string, int32]{baseClient: &baseClient[string, int32]{keySerializer: cache.keySerializer}}}); err == nil {
		t.Fatal("expected an unreadable key")
	}
	cache.Put("a", 11)
	if !cache.disabled || cache.Size() != 0 {
		t.Fatal("unreadable key failed to disable front")
	}
}

func TestPOFRefreshExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := pofRefreshCache[int32](nil, NearCacheOptions{TTL: time.Second})
		cache.Put("a", 1)
		time.Sleep(700 * time.Millisecond)
		if err := pofChange(cache, []byte{0x15, 0x41, 2}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(700 * time.Millisecond)
		if v := cache.Get("a"); v == nil || *v != 2 {
			t.Fatal(v)
		}
		time.Sleep(300 * time.Millisecond)
		if err := pofChange(cache, []byte{0x15, 0x41, 3}); err != nil || cache.Size() != 0 {
			t.Fatal("revived expired entry", err)
		}
	})
}
