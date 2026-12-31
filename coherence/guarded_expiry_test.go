/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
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

func TestGuardedExpiryAdmission(t *testing.T) {
	view, calls := viewBulkFixture(t)
	w := &WritableQueryCache[string, string]{view: view}
	alias := *w
	rows := []Entry[string, string]{{Key: "a", Value: "one"}, {Key: "b", Value: "two"}}
	ctx := t.Context()
	for _, ttl := range []time.Duration{time.Minute, ExpiryNever, time.Nanosecond} {
		view.bc.cacheOpts.DefaultExpiry = ttl
		for _, existing := range []bool{false, true} {
			alias.existingOnly = existing
			if ok, err := alias.Put(ctx, "a", "one"); ok || !errors.Is(err, ErrGuardedExpiry) {
				t.Fatal(ok, err)
			}
			if result, err := alias.PutAll(ctx, rows); len(result) != 0 || !errors.Is(err, ErrGuardedExpiry) {
				t.Fatal(result, err)
			}
			if _, err := alias.PutReturning(ctx, "a", "one"); !errors.Is(err, ErrGuardedExpiry) {
				t.Fatal(err)
			}
		}
		view.bc.cacheOpts.DefaultExpiry = 0
		if ok, err := w.PutWithExpiry(ctx, "a", "one", ttl); ok || !errors.Is(err, ErrGuardedExpiry) {
			t.Fatal(ok, err)
		}
		if result, err := w.PutAllWithExpiry(ctx, rows, ttl); len(result) != 0 || !errors.Is(err, ErrGuardedExpiry) {
			t.Fatal(result, err)
		}
	}
	if _, err := w.PutWithExpiry(ctx, "a", "one", -time.Second); err == nil || errors.Is(err, ErrGuardedExpiry) {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := w.PutAllWithExpiry(cancelled, rows, time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	w.MakeReadOnly()
	if _, err := alias.PutWithExpiry(ctx, "a", "one", 0); !errors.Is(err, ErrViewReadOnly) {
		t.Fatal(err)
	}
	if _, err := alias.PutAllWithExpiry(ctx, rows, time.Minute); !errors.Is(err, ErrViewReadOnly) {
		t.Fatal(err)
	}
	select {
	case <-calls:
		t.Fatal("dispatched failed guard preflight")
	default:
	}
}
