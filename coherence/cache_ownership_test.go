/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestGRPCReleaseOwner(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, _ := newListenerSession(t, protocol, false)
			cache, m := destroyPair(t, s)
			if cache == m {
				t.Fatal("default gRPC must keep independent handles")
			}
			for _, owner := range []NamedMap[int, string]{cache, m} {
				called := make(chan error, 2)
				owner.AddLifecycleListener(NewMapLifecycleListener[int, string]().OnReleased(func(e MapLifecycleEvent[int, string]) {
					if e.Source() != owner {
						called <- errors.New("Released has the wrong source")
						return
					}
					// A release callback can synchronously reacquire its name.
					if owner == cache {
						_, err := GetNamedCache[int, string](s, "orders")
						called <- err
					} else {
						_, err := GetNamedMap[int, string](s, "orders")
						called <- err
					}
				}))
				done := runListenerOp(func() error { owner.Release(); return nil })
				requireListenerSuccess(t, called)
				requireListenerSuccess(t, done)
				owner.Release()
				select {
				case <-called:
					t.Fatal("duplicate release callback")
				default:
				}
			}
			c2, m2 := destroyPair(t, s)
			if c2 == cache || m2 == m || c2 == m2 {
				t.Fatal("expected two fresh handles")
			}
		})
	}
}

func TestStaleReleaseDuringRecovery(t *testing.T) {
	s, _ := newListenerSession(t, "v1", false)
	cache, m := destroyPair(t, s)
	cache.Release()
	m.Release()
	c2, m2 := destroyPair(t, s)
	// Simulate the active v1 recovery attempt shared by both replacement handles.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r := &s.cacheRecovery
	r.mu.Lock()
	r.attempt = cancel
	r.mu.Unlock()
	defer func() { r.mu.Lock(); r.attempt = nil; r.mu.Unlock() }()
	cache.Release()
	m.Release()
	c3, m3 := destroyPair(t, s)
	if ctx.Err() != nil || c2 != c3 || m2 != m3 {
		t.Fatal("retired handle disturbed replacement ownership or recovery")
	}
}

func TestSharedCacheHandles(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		for _, order := range []string{"map first", "cache first"} {
			t.Run(protocol+"/"+order, func(t *testing.T) {
				s, _ := scriptedSession(t, protocol, false, nil, WithSharedCacheHandles())
				const name = "orders"
				var first NamedMap[int, string]
				var err error
				if order == "map first" {
					first, err = GetNamedMap[int, string](s, name)
				} else {
					first, err = GetNamedCache[int, string](s, name)
				}
				if err != nil {
					t.Fatal(err)
				}
				cache, m := destroyPair(t, s)
				if first != cache || m != cache || s.getNamedMapClient(name) != nil {
					t.Fatal("expected just one registered owner")
				}
				if bad, err := GetNamedMap[string, string](s, name); bad != nil || err == nil {
					t.Fatal("accepted a conflicting key type")
				}
				if bad, err := GetNamedCache[int, int](s, name); bad != nil || err == nil {
					t.Fatal("accepted a conflicting value type")
				}
				if bad, err := GetNamedCache[int, string](s, name, WithExpiry(time.Second)); bad != nil || err == nil {
					t.Fatal("changed the shared default expiry")
				}
				var callbacks int
				m.AddLifecycleListener(NewMapLifecycleListener[int, string]().OnReleased(func(e MapLifecycleEvent[int, string]) {
					callbacks++
					if e.Source() != first {
						t.Error("wrong release owner")
					}
				}))
				if order == "map first" {
					cache.Release()
				} else {
					m.Release()
				}
				if _, err := first.Get(t.Context(), 1); !errors.Is(err, ErrReleased) {
					t.Fatalf("retired alias returned %v", err)
				}
				fresh, next := destroyPair(t, s)
				first.Release()
				if fresh != next || fresh == first || callbacks != 1 || s.getNamedCacheClient(name) != fresh {
					t.Fatal("stale release, duplicate callback or incorrect replacement")
				}
				if protocol == "v1" {
					if id := s.getCacheID(name); id == nil || *id != 2 {
						t.Fatal("conflict or alias caused an extra ensure, or lost the replacement ID")
					}
				}
				s.Close()
				if h, err := GetNamedMap[int, string](s, name); h != nil || !errors.Is(err, ErrClosed) {
					t.Fatalf("acquisition after close returned %v", err)
				}
			})
		}
	}
}

func TestSharedCacheOptions(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, _ := scriptedSession(t, protocol, false, nil, WithTransport(TransportGRPC), WithSharedCacheHandles())
			if h, err := GetNamedCache[int, string](s, " "); h != nil || err == nil {
				t.Fatal("accepted blank name")
			}
			if h, err := GetNamedMap[int, string](s, "test", WithExpiry(time.Second)); h != nil || err == nil {
				t.Fatal("accepted expiry on a map")
			}
			c, err := GetNamedCache[int, string](s, "test", WithExpiry(time.Microsecond))
			if err != nil {
				t.Fatal(err)
			}
			for _, options := range [][]func(*CacheOptions){nil, {WithExpiry(time.Millisecond)}} {
				if h, err := GetNamedCache[int, string](s, "test", options...); err != nil || h != c {
					t.Fatalf("rejected matching effective expiry: %v", err)
				}
			}
			for _, options := range [][]func(*CacheOptions){nil, {WithExpiry(0)}} {
				if h, err := GetNamedMap[int, string](s, "test", options...); h != nil || err == nil {
					t.Fatal("a map adopted a nonzero default expiry")
				}
			}
			c.Release()
			near := NearCacheOptions{HighUnits: 8, InvalidationStrategy: ListenPresent}
			calls := 0
			m, err := GetNamedMap[int, string](s, "test", func(o *CacheOptions) {
				calls++
				o.NearCacheOptions = &near
			})
			if err != nil || calls != 1 {
				t.Fatalf("options applied %d times: %v", calls, err)
			}
			if h, err := GetNamedCache[int, string](s, "test", WithNearCache(&near)); h != m || err != nil {
				t.Fatalf("matching near-cache options rejected: %v", err)
			}
			near.HighUnits++
			for _, options := range [][]func(*CacheOptions){nil, {WithNearCache(&near)}} {
				if h, err := GetNamedCache[int, string](s, "test", options...); h != nil || err == nil {
					t.Fatal("accepted conflicting near-cache options")
				}
			}
		})
	}
}
