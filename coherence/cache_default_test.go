/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"testing"
	"time"
)

func TestCacheDefaultReuse(t *testing.T) {
	s, _ := newListenerSession(t, "v0", false)
	for _, ttl := range []time.Duration{0, time.Minute, ExpiryNever, time.Nanosecond} {
		name := ttl.String()
		first, err := GetNamedCache[int, string](s, name, WithExpiry(ttl))
		if err != nil {
			t.Fatal(err)
		}
		aliases := []func(*CacheOptions){WithExpiry(singlePutExpiry(ttl)), WithExpiry(ttl)}
		for _, opts := range [][]func(*CacheOptions){nil, aliases[:1], aliases[1:]} {
			next, err := GetNamedCache[int, string](s, name, opts...)
			if err != nil || next != first {
				t.Fatalf("%s: compatible reuse %v", name, err)
			}
		}
		for _, other := range []time.Duration{0, time.Minute, ExpiryNever} {
			if ttl == other {
				continue
			}
			calls := 0
			_, err = GetNamedCache[int, string](s, name, func(o *CacheOptions) { calls++; o.DefaultExpiry = other })
			if err == nil || calls != 1 {
				t.Errorf("expiry %s then %s: %v, calls %d", ttl, other, err, calls)
			}
		}
		if first.getBaseClient().cacheOpts.DefaultExpiry != ttl {
			t.Fatal("default changed on existing handle")
		}
		first.Release()
		fresh, err := GetNamedCache[int, string](s, name)
		if err != nil || fresh == first || fresh.getBaseClient().cacheOpts.DefaultExpiry != 0 {
			t.Fatalf("fresh %s: %v", name, err)
		}
	}
}
