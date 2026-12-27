/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
)

func TestLivePOFExpiry(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the isolated Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	s := accountSession(t, ctx, address, 2)
	checkUnsupportedMessaging(t, ctx, s)
	for _, store := range []string{"java", "pof"} {
		t.Run(store, func(t *testing.T) {
			t.Parallel()
			const ttl = 2 * time.Second
			cache, err := coherence.GetNamedCache[string, account](s, store+"-ttl-"+uuid.NewString(), coherence.WithExpiry(ttl))
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := cache.Destroy(ctx); err != nil {
					t.Error(err)
				}
			}()
			currency := "EUR"
			a := account{Owner: "Ada", Balance: 42, Currency: &currency}
			if _, err = cache.Put(ctx, "default", a); err != nil {
				t.Fatal(err)
			}
			if _, err = cache.PutWithExpiry(ctx, "single", a, ttl); err != nil {
				t.Fatal(err)
			}
			if _, err = cache.PutWithExpiry(ctx, "keep", a, time.Minute); err != nil {
				t.Fatal(err)
			}

			batch := map[string]account{"b": a, "c": a}
			if err := cache.PutAllWithExpiry(ctx, batch, ttl); !errors.Is(err, coherence.ErrBulkExpiryUnsupported) {
				t.Fatalf("expected bulk expiry rejection, got %v", err)
			}
			if size, err := cache.Size(ctx); err != nil || size != 3 {
				t.Fatalf("rejected batch changed size: %d, %v", size, err)
			}
			if err := cache.PutAllWithExpiry(ctx, batch, 0); err != nil {
				t.Fatal(err)
			}
			keys := []string{"default", "single"}
			for _, key := range keys {
				if v, err := cache.Get(ctx, key); err != nil || !validAccount(v, 42) {
					t.Fatalf("initial %s: %v, %v", key, v, err)
				}
			}
			// Wait for actual backing-store expiry, not a fixed sleep.
			watch, stop := context.WithTimeout(ctx, 12*time.Second)
			defer stop()
			for _, key := range keys {
				for {
					present, err := cache.ContainsKey(watch, key)
					if err != nil {
						t.Fatalf("expiry %s: %v", key, err)
					}
					if !present {
						break
					}
					select {
					case <-watch.Done():
						t.Fatalf("%s did not expire: %v", key, watch.Err())
					case <-time.After(100 * time.Millisecond):
					}
				}
			}
			for _, key := range []string{"keep", "b", "c"} {
				if v, err := cache.Get(ctx, key); err != nil || !validAccount(v, 42) {
					t.Fatalf("expected unexpired value for %s: %v, %v", key, v, err)
				}
			}
		})
	}
}
