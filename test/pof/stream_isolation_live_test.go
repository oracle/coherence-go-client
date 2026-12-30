/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	c "github.com/oracle/coherence-go-client/v2/coherence"
)

// Exercise reentrant RPCs while unread responses remain on the same session.
func TestLiveStreamIsolation(t *testing.T) {
	runAggregationCases(t, "isolation", func(t *testing.T, ctx context.Context, s *c.Session, m c.NamedMap[string, any], _, _ string) {
		sibling, err := c.GetNamedMap[string, any](s, m.Name()+"-other")
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := sibling.Destroy(ctx); err != nil {
				t.Error(err)
			}
		}()
		keys := make([]string, 24)
		for i := range keys {
			k := fmt.Sprintf("k%02d", i)
			keys[i] = k
			if _, err := m.Put(ctx, k, k); err != nil {
				t.Fatal(err)
			}
		}
		check := func(target c.NamedMap[string, any], key string) {
			t.Helper()
			nested, cancel := context.WithTimeout(ctx, 4*time.Second)
			defer cancel()
			if v, err := target.Get(nested, key); err != nil || v == nil || *v != key {
				t.Fatalf("nested read %s on %s: %v %v", key, target.Name(), v, err)
			}
		}
		calls := 0
		visit := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
			calls++
			check(m, keys[0])
		}
		for _, err := range c.StreamKeys(ctx, m, nil) {
			visit(err)
			if _, err := sibling.Put(ctx, "nested", "nested"); err != nil {
				t.Fatal(err)
			}
			check(sibling, "nested")
			listener := c.NewMapListener[string, any]()
			if err := sibling.AddListener(ctx, listener); err != nil {
				t.Fatal(err)
			}
			if err := sibling.RemoveListener(ctx, listener); err != nil {
				t.Fatal(err)
			}
			break
		}
		for _, err := range c.StreamEntries(ctx, m, nil) {
			visit(err)
			break
		}
		for _, err := range c.StreamValues(ctx, m, nil) {
			visit(err)
			break
		}
		for _, err := range c.StreamKeyPages(ctx, m, nil, 2) {
			visit(err)
			break
		}
		for _, err := range c.PagedKeys(ctx, m) {
			visit(err)
			break
		}
		sub, stop := context.WithCancel(ctx)
		defer stop()
		for row := range m.GetAll(sub, keys) {
			visit(row.Err)
			break
		}
		stop()
		if calls != 6 {
			t.Fatalf("only %d iterators returned a row", calls)
		}
		seen := 0
		for _, err := range c.StreamKeys(ctx, m, nil) {
			if err != nil {
				t.Fatal(err)
			}
			seen++
		}
		if seen != len(keys) {
			t.Fatalf("reused stream returned %d keys", seen)
		}
		check(m, keys[0])
	})
}
