/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"testing"

	c "github.com/oracle/coherence-go-client/v2/coherence"
)

func TestLivePageFrames(t *testing.T) {
	runAggregationCases(t, "pageframes", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		check := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}

		check(m.PutAll(ctx, map[string]any{"null": nil, "empty": "", "live": "ok"}))
		seen := make(map[string]bool)
		for row, err := range c.PagedEntries(ctx, m) {
			check(err)
			if seen[row.Key] {
				t.Fatal("duplicate key")
			}
			seen[row.Key] = true
			switch row.Key {
			case "null":
				if row.Value != nil {
					t.Fatal("lost null")
				}
			case "empty":
				if row.Value == nil || *row.Value != "" {
					t.Fatal("lost empty string")
				}
			case "live":
				if row.Value == nil || *row.Value != "ok" {
					t.Fatal("lost value")
				}
			default:
				t.Fatal("extra key")
			}
		}
		if len(seen) != 3 {
			t.Fatal(seen)
		}
		for key, err := range c.PagedKeys(ctx, m) {
			check(err)
			if !seen[key] {
				t.Fatal(key)
			}
			delete(seen, key)
		}
		if len(seen) != 0 {
			t.Fatal("missing keys")
		}
	})
}
