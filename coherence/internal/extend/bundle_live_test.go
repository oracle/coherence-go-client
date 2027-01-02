/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func testBundledReads(t *testing.T, parent context.Context, s, other *coherence.Session) {
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	source, err := coherence.GetNamedMap[any, any](s, "bundle-read")
	check(t, err)
	peer, err := coherence.GetNamedCache[any, any](other, "bundle-read")
	check(t, err)
	check(t, peer.PutAll(ctx, map[any]any{int32(42): "int", int64(42): "long", "null": nil, "zero": int32(0), "binary": pof.Binary{7, 8}}))
	keys := []any{int32(42), int64(42), "null", "absent", "zero", "binary", "binary"}
	// Only a full group can fire within the test deadline.
	b, err := coherence.NewReadBundler(source, len(keys), time.Hour)
	check(t, err)
	defer b.Close()
	type answer struct {
		i     int
		value *any
		found bool
		err   error
	}
	results := make(chan answer, len(keys))
	for i, k := range keys {
		go func() { v, ok, e := b.Get(ctx, k); results <- answer{i, v, ok, e} }()
	}
	for range keys {
		r := <-results
		check(t, r.err)
		if r.found != (r.i != 3) || (r.value == nil) != (r.i == 2 || r.i == 3) {
			t.Fatalf("wrong presence for %v", keys[r.i])
		}
		if r.value == nil {
			continue
		}
		if r.i >= 5 {
			bin, ok := (*r.value).(pof.Binary)
			if !ok || len(bin) != 2 || bin[0] != 7 {
				t.Fatalf("shared or invalid binary: %T %v", *r.value, *r.value)
			}
			bin[0] = 99
		} else if *r.value != []any{"int", "long", nil, nil, int32(0)}[r.i] {
			t.Fatalf("key %v returned %T %v", keys[r.i], *r.value, *r.value)
		}
	}
	source.Release()
	if _, _, err = b.Get(ctx, "absent"); !errors.Is(err, coherence.ErrReleased) {
		t.Fatalf("released source: %v", err)
	}
	t.Log("bundled reads preserved integer widths, absent, null, zero and independent binary values")
}

func bundlePair(t *testing.T, a, b func() error) {
	t.Helper()
	first := make(chan error, 1)
	go func() { first <- a() }()
	second := b()
	check(t, <-first)
	check(t, second)
}

// These two keys share a partition. Java independently verifies
// their final values in the same cache after the Go sessions close.
func testBundledAssociation(t *testing.T, ctx context.Context, c coherence.NamedMap[associated, int64], first, second associated) {
	t.Helper()
	w, err := coherence.NewWriteBundler(c, 2, time.Hour)
	check(t, err)
	defer w.Close()
	r, err := coherence.NewReadBundler(c, 2, time.Hour)
	check(t, err)
	defer r.Close()
	lookup := func(key associated, want int64) error {
		v, found, err := r.Get(ctx, key)
		if err == nil && (!found || v == nil || *v != want) {
			return errors.New("associated keys were merged")
		}
		return err
	}
	bundlePair(t, func() error { return lookup(first, 73) }, func() error { return lookup(second, 79) })
	bundlePair(t, func() error { return w.Put(ctx, first, 83) }, func() error { return w.Put(ctx, second, 89) })
	bundlePair(t, func() error { return lookup(first, 83) }, func() error { return lookup(second, 89) })
	bundlePair(t, func() error { return w.Put(ctx, first, 73) }, func() error { return w.Put(ctx, second, 79) })
}

func testBundledWrites(t *testing.T, parent context.Context, s, other *coherence.Session) {
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	cache, err := coherence.GetNamedCache[string, int32](s, "bundle-write", coherence.WithExpiry(1500*time.Millisecond))
	check(t, err)
	peer, err := coherence.GetNamedCache[string, int32](other, "bundle-write")
	check(t, err)
	near, err := coherence.NewNearReader(ctx, cache)
	check(t, err)
	defer near.Close()
	_, err = cache.PutWithExpiry(ctx, "one", 11, coherence.ExpiryNever)
	check(t, err)
	expect := func(get func(context.Context, string) (*int32, error), key string, want int32) {
		t.Helper()
		v, err := get(ctx, key)
		check(t, err)
		if v == nil || *v != want {
			t.Fatalf("expected %s = %d, got %v", key, want, v)
		}
	}
	expect(near.Get, "one", 11)
	b, err := coherence.NewWriteBundler(cache, 2, time.Hour)
	check(t, err)
	defer b.Close()
	if err = b.PutWithExpiry(ctx, "bad", 1, time.Nanosecond); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("invalid ttl admitted: %v", err)
	}
	bundlePair(t, func() error { return b.PutWithExpiry(ctx, "one", 21, 0) }, func() error { return b.PutWithExpiry(ctx, "two", 22, 0) })
	expect(near.Get, "one", 21)
	expect(peer.Get, "two", 22)
	bundlePair(t, func() error { return b.Remove(ctx, "one") }, func() error { return b.Remove(ctx, "absent") })
	if v, e := near.Get(ctx, "one"); e != nil || v != nil {
		t.Fatalf("stale near reader: %v %v", v, e)
	}
	bundlePair(t, func() error { return b.PutWithExpiry(ctx, "never", 31, coherence.ExpiryNever) }, func() error { return b.PutWithExpiry(ctx, "two", 32, coherence.ExpiryNever) })
	bundlePair(t, func() error { return b.Put(ctx, "short", 41) }, func() error { return b.Put(ctx, "brief", 42) })
	expect(peer.Get, "short", 41)
	expect(peer.Get, "brief", 42)
	for _, key := range []string{"short", "brief"} {
		for {
			_, ok, e := peer.Lookup(ctx, key)
			check(t, e)
			if !ok {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	expect(peer.Get, "never", 31)
	expect(peer.Get, "two", 32)
	if n, e := peer.Size(ctx); e != nil || n != 2 {
		t.Fatalf("unexpected rows: %d %v", n, e)
	}
	t.Log("bulk writes, verified removals, near invalidation and default, positive and never expiry")
}

func testBundleProfile(t *testing.T, ctx context.Context, c coherence.NamedCache[string, int32], version int32) {
	t.Helper()
	b, err := coherence.NewWriteBundler(c, 1, time.Second)
	check(t, err)
	defer b.Close()
	for _, ttl := range []time.Duration{time.Minute, coherence.ExpiryNever} {
		err = b.PutWithExpiry(ctx, "expiring", 55, ttl)
		if version == 10 {
			if !errors.Is(err, coherence.ErrUnsupportedOperation) || errors.Is(err, coherence.ErrUncertainMutation) {
				t.Fatalf("v10 expiry: %v", err)
			}
		} else {
			check(t, err)
		}
	}
	check(t, b.Put(ctx, "ordinary", 56))
	read, err := coherence.NewReadBundler(c, 1, time.Second)
	check(t, err)
	defer read.Close()
	if v, ok, e := read.Get(ctx, "ordinary"); e != nil || !ok || v == nil || *v != 56 {
		t.Fatalf("ordinary: %v %v", v, e)
	}
	if v, ok, e := read.Get(ctx, "expiring"); e != nil || ok != (version == 11) || ok && (v == nil || *v != 55) {
		t.Fatalf("expiry: %v %v %v", ok, v, e)
	}
	check(t, b.Remove(ctx, "ordinary"))
	check(t, b.Remove(ctx, "absent"))
	t.Logf("NamedCache %d bundled read and write profile verified", version)
}
