/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"iter"
	"os"
	"testing"

	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveNullableRows(t *testing.T) {
	runAggregationCases(t, "nullablerows", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		check := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		peer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		check(err)
		defer peer.Close()
		checkNegotiated(t, peer, format)
		r, err := c.GetNamedMap[string, int32](peer, m.Name())
		check(err)
		check(m.PutAll(ctx, map[string]any{"n": nil, "z": int32(0), "v": int32(42)}))
		proc := processors.ExtractWith(extractors.Identity[int32]())
		keys := []string{"n", "z", "v"}
		for name, rows := range map[string]iter.Seq2[c.Entry[string, *int32], error]{
			"bulk":   c.StreamGetAll(ctx, r, append(keys, "missing")),
			"keys":   c.StreamInvokeAllKeys[string, int32, int32](ctx, r, keys, proc),
			"filter": c.StreamInvokeAllFilter[string, int32, int32](ctx, r, filters.Always(), proc),
		} {
			want := map[string]int32{"n": 0, "z": 0, "v": 42}
			for row, err := range rows {
				check(err)
				value, ok := want[row.Key]
				if !ok || (row.Value == nil) != (row.Key == "n") || row.Value != nil && *row.Value != value {
					t.Fatalf("%s unexpected row %+v", name, row)
				}
				delete(want, row.Key)
			}
			if len(want) != 0 {
				t.Fatalf("%s missing %v", name, want)
			}
		}
		for _, err := range c.StreamInvokeAllKeys[string, int32, int32](ctx, r, nil, proc) {
			check(err)
			t.Fatal("empty invocation produced a row")
		}
		for _, err := range c.StreamGetAll(ctx, r, keys) {
			check(err)
			break
		}
		value, err := r.Get(ctx, "v")
		check(err)
		if value == nil || *value != 42 {
			t.Fatal("reuse after break")
		}
	})
}
