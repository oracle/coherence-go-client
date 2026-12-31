/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"os"
	"testing"

	c "github.com/oracle/coherence-go-client/v2/coherence"
)

func TestLiveLookup(t *testing.T) {
	runAggregationCases(t, "lookup", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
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
		near, err := c.NewNearReader(ctx, r)
		check(err)
		defer near.Close()
		for _, reader := range []interface {
			Lookup(context.Context, string) (*int32, bool, error)
			GetOrDefault(context.Context, string, int32) (*int32, error)
		}{r, near} {
			for range 2 {
				for key, want := range map[string]int32{"n": 0, "z": 0, "v": 42, "missing": -77} {
					v, found, err := reader.Lookup(ctx, key)
					check(err)
					if found != (key != "missing") || (v == nil) != (key == "n" || !found) || v != nil && *v != want {
						t.Fatalf("lookup %q value=%v present=%v", key, v, found)
					}
					if v != nil {
						*v = 13
					}
					v, err = reader.GetOrDefault(ctx, key, -77)
					check(err)
					if (v == nil) != (key == "n") || v != nil && *v != want {
						t.Fatalf("default %q value=%v", key, v)
					}
				}
			}
			stopped, cancel := context.WithCancel(ctx)
			cancel()
			if _, present, err := reader.Lookup(stopped, "v"); err == nil || present {
				t.Fatal("canceled lookup succeeded")
			}
		}
		if format == "pof" {
			enc, err := c.NewEncodedNearReader(ctx, r)
			check(err)
			defer enc.Close()
			for range 2 {
				v, ok, err := enc.Lookup(ctx, "n")
				check(err)
				if !ok || v == nil || string(v.Bytes()) != "\x15\x64" {
					t.Fatal("lost encoded null")
				}
			}
		}
	})
}
