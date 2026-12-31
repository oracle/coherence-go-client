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
	"strconv"
)

func TestLivePageFlow(t *testing.T) {
	runAggregationCases(t, "pageflow", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		check := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}

		data := make(map[string]any, 400)
		for i := range 400 {
			data[strconv.Itoa(i)] = int32(i)
		}
		check(m.PutAll(ctx, data))
		for key, err := range c.PagedKeys(ctx, m) {
			check(err)
			if _, ok := data[key]; !ok {
				t.Fatal("unexpected key")
			}
			v, err := m.Get(ctx, key)
			check(err)
			if v == nil {
				t.Fatal("nested read failed")
			}
			break
		}
		for row, err := range c.PagedEntries(ctx, m) {
			check(err)
			if _, ok := data[row.Key]; !ok || row.Value == nil {
				t.Fatal("unexpected or duplicate entry")
			}
			delete(data, row.Key)
		}
		if len(data) != 0 {
			t.Fatalf("missing %d rows", len(data))
		}
	})
}
