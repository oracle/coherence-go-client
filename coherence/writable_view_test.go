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

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestWritableViewGuard(t *testing.T) {
	key := filters.Equal(extractors.Key[string](), "inside")
	value := filters.Equal(extractors.Identity[string](), "inside")
	for _, ok := range []filters.Filter{
		filters.Always(), filters.Never(), key,
		filters.Equal(extractors.Key(extractors.Extract[string]("tenant.name")), "west"),
		filters.And(key, filters.Not(filters.Equal(extractors.Pof[int64](1).FromKey(), int64(2)))),
	} {
		if !filters.IsKeyPredicate(ok) {
			t.Errorf("rejected key selector %T", ok)
		}
	}
	for _, bad := range []filters.Filter{
		nil, value, filters.Present(), filters.Or(key, value), filters.Not(filters.And(key, filters.Present())),
		filters.Equal(extractors.Key(extractors.Extract[string]("name()")), "west"),
		filters.Equal(extractors.Pof[int64](1), int64(2)), filters.InKeySet(key, "inside"),
	} {
		if filters.IsKeyPredicate(bad) {
			t.Errorf("accepted %T", bad)
		}
		if _, err := NewWritableQueryCache[string, int32](t.Context(), nil, bad); err == nil || err.Error() != "a writable view requires a key-only predicate" {
			t.Errorf("unexpected error %v", err)
		}
	}
	// No source is supplied, so any dispatch would panic.
	w := &WritableQueryCache[string, int32]{view: &ContinuousQueryCache[string, int32]{predicate: &viewPredicate{}}}
	if _, err := w.Remove(t.Context(), "k"); !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w.view.status.State = ViewReady
	if _, err := w.Put(ctx, "k", 4); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	w.view.status.State = ViewClosed
	if _, err := w.Put(t.Context(), "k", 4); !errors.Is(err, ErrViewClosed) {
		t.Fatal(err)
	}
}

func TestWritableViewDecision(t *testing.T) {
	for _, result := range []*[]any{nil, {}, {nil}, {false, nil}, {true, true}, {true, nil, nil}, {[]any{true}, nil}} {
		if _, err := writeDecision(result); err == nil {
			t.Errorf("accepted %v", result)
		}
	}
	for _, value := range []any{true, nil} {
		if applied, err := writeDecision(&[]any{value, nil}); err != nil || applied != (value != nil) {
			t.Errorf("unexpected result %v %v", applied, err)
		}
	}
}
