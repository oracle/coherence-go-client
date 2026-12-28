/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveQueryControls(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s := accountSession(t, ctx, address, 2)
	jsonSession, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText())
	if err != nil {
		t.Fatal(err)
	}
	defer jsonSession.Close()
	checkNegotiated(t, jsonSession, "json")
	for _, service := range []string{"pof", "java"} {
		t.Run(service, func(t *testing.T) {
			name := service + "-query-" + uuid.NewString()
			cache, err := coherence.GetNamedCache[string, any](s, name)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := cache.Destroy(ctx); err != nil {
					t.Error(err)
				}
			}()
			checkKeys := func(source coherence.NamedMap[string, any], f filters.Filter, want ...string) {
				t.Helper()
				var got []string
				for row := range source.KeySetFilter(ctx, f) {
					if row.Err != nil {
						t.Fatal(row.Err)
					}
					got = append(got, row.Key)
				}
				slices.Sort(got)
				if !slices.Equal(got, want) {
					t.Fatalf("%T: got %v, want %v", f, got, want)
				}
			}
			keys := func(f filters.Filter, want ...string) { t.Helper(); checkKeys(cache, f, want...) }
			replace := func(entries map[string]any) {
				t.Helper()
				if err := cache.Clear(ctx); err != nil {
					t.Fatal(err)
				}
				if err := cache.PutAll(ctx, entries); err != nil {
					t.Fatal(err)
				}
			}
			id := extractors.Identity[any]()
			collections := func() {
				t.Helper()
				keys(filters.Contains[any](id, nil), "both")
				keys(filters.Contains[any](id, int32(1)), "int")
				keys(filters.ContainsAll[any](id, int32(0), int64(1)), "both")
				keys(filters.ContainsAny[any](id, int32(0), int64(1)), "both", "one")
				keys(filters.ContainsAll(id), "both", "empty", "int", "one")
				keys(filters.ContainsAny(id))
			}
			replace(map[string]any{"both": []any{int32(0), int64(1), nil}, "int": []any{int32(1)}, "one": []any{int64(1)}, "empty": []any{}})
			collections()
			if os.Getenv("GO_POF_TEST_PEER") == "1" {
				if err := cache.Clear(ctx); err != nil {
					t.Fatal(err)
				}
				fmt.Println("PEER arrays", name)
				var n int
				if _, err := fmt.Fscanln(os.Stdin, &n); err != nil || n != 4 {
					t.Fatalf("Java array setup: %d, %v", n, err)
				}
				collections()
			}
			replace(map[string]any{"a": "A_0", "b": "Abc", "c": "abc"})
			str := extractors.Identity[string]()
			escaped := filters.LikeWithEscape(str, "a!_%", '!', true)
			keys(escaped, "a")
			jsonCache, err := coherence.GetNamedCache[string, any](jsonSession, name)
			if err != nil {
				t.Fatal(err)
			}
			checkKeys(jsonCache, escaped, "a")
			jsonCache.Release()
			keys(filters.LikeWithEscape(str, "A£_%", '£', false), "a")
			keys(filters.Regex(str, "A.*").And(filters.Not(filters.Like(str, "%c", false))), "a")
			currency := "EUR"
			replace(map[string]any{"a": account{Owner: "Ada", Balance: 42, Currency: &currency}, "b": account{Owner: "Bob"}})
			multi := extractors.Multi("owner,balance")
			keys(filters.Contains[any](multi, int64(42)).And(filters.Regex(extractors.Extract[string]("owner"), "A.*")), "a")
			proc := processors.ExtractWith(multi)
			check := func(key string, want []any) {
				t.Helper()
				v, err := coherence.Invoke[string, any, []any](ctx, cache, key, proc)
				if err != nil || v == nil || !slices.Equal(*v, want) {
					t.Fatalf("%s: got %v, want %v: %v", key, v, want, err)
				}
			}
			check("a", []any{"Ada", int64(42)})
			check("missing", []any{nil, nil})
			nullable := processors.ExtractWith(extractors.Multi("currency,balance"))
			want := map[string][]any{"a": {"EUR", int64(42)}, "b": {nil, int64(0)}}
			for row := range coherence.InvokeAllKeys[string, any, []any](ctx, cache, []string{"a", "b"}, nullable) {
				expected, ok := want[row.Key]
				if row.Err != nil || !ok || !slices.Equal(row.Value, expected) {
					t.Fatalf("projection: %+v", row)
				}
				delete(want, row.Key)
			}
			if len(want) != 0 {
				t.Fatalf("missing projections %v", want)
			}
			bad := processors.ExtractWith(extractors.Multi("owner,absent"))
			if _, err = coherence.Invoke[string, any, []any](ctx, cache, "a", bad); err == nil {
				t.Fatal("unknown Account property accepted")
			}
			check("a", []any{"Ada", int64(42)})
		})
	}
}

// The default escape is NUL (disabled). The digit '0' is a real escape
// only when selected explicitly, so the first four queries differ.
func TestLiveLike(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	id := extractors.Identity[string]()
	tests := []struct {
		name   string
		filter filters.Filter
		want   []string
	}{
		{"prefix", filters.Like(id, "0%", false), []string{"0", "0%", "012", "0A", "0_", "0a"}},
		{"single", filters.Like(id, "0_", false), []string{"0%", "0A", "0_", "0a"}},
		{"percent", filters.LikeWithEscape(id, "0%", '0', false), []string{"%"}},
		{"underscore", filters.LikeWithEscape(id, "0_", '0', false), []string{"_"}},
		{"case", filters.Like(id, "0a", false), []string{"0a"}},
		{"ignore-case", filters.Like(id, "0a", true), []string{"0A", "0a"}},
		{"escape-case", filters.LikeWithEscape(id, "a!_%", '!', true), []string{"A_0"}},
		{"unicode", filters.LikeWithEscape(id, "a£%%", '£', false), []string{"a%1"}},
	}
	rows := make(map[string]string)
	for _, v := range []string{"0", "012", "0A", "0a", "0%", "0_", "%", "_", "A_0", "a%1", "Abc"} {
		rows[v] = v
	}
	for _, format := range []string{"json", "pof"} {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		checkNegotiated(t, s, format)
		for _, store := range []string{"pof", "java"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				cache, err := coherence.GetNamedCache[string, string](s, store+"-like-"+uuid.NewString())
				if err != nil {
					t.Fatal(err)
				}
				defer cache.Release()
				if err = cache.PutAll(ctx, rows); err != nil {
					t.Fatal(err)
				}
				for _, tc := range tests {
					t.Run(tc.name, func(t *testing.T) {
						var got []string
						for key, err := range coherence.StreamKeys(ctx, cache, tc.filter) {
							if err != nil {
								t.Fatal(err)
							}
							got = append(got, key)
						}
						slices.Sort(got)
						if !slices.Equal(got, tc.want) {
							t.Fatalf("got %v, want %v", got, tc.want)
						}
					})
				}
			})
		}
	}
}
