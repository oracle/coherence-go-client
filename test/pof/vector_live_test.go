/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLiveVectors(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	if strings.HasPrefix(os.Getenv("GO_POF_TEST_CE"), "14.1.2-") {
		t.Skip("CE 14.1.2 lacks the AI classes")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()
	session, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat("pof"))
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	checkNegotiated(t, session, "pof")
	x, y := pof.FloatVector{1, 0, 0}, pof.FloatVector{0, 1, 0}
	for _, store := range []string{"pof", "java"} {
		for _, tc := range []struct {
			name          string
			query         pof.Vector
			first, second any
		}{
			{"float", x, x, y},
			{"byte", pof.ByteVector{1, 0}, pof.ByteVector{1, 0}, pof.ByteVector{0, 1}},
			{"bit", pof.BitVector{1}, pof.BitVector{1}, pof.BitVector{2}},
			{"document", x, pof.DocumentChunk{Text: "one", Metadata: map[string]any{"page": int32(1)}, Vector: x}, pof.DocumentChunk{Text: "two", Vector: y}},
		} {
			t.Run(store+"/"+tc.name, func(t *testing.T) {
				name := store + "-vector-" + uuid.NewString()
				cache, err := coherence.GetNamedCache[any, any](session, name)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if e := cache.Destroy(ctx); e != nil {
						t.Error(e)
					}
				}()
				expected := map[any]any{int32(1): tc.first, int64(1): tc.second}
				if err = cache.PutAll(ctx, expected); err != nil {
					t.Fatal(err)
				}
				frame := func(v any) []byte {
					t.Helper()
					data, err := pof.NewSerializer[any](nil).Serialize(v)
					if err != nil {
						t.Fatal(err)
					}
					return data
				}
				for k, v := range expected {
					got, err := cache.Get(ctx, k)
					if err != nil || got == nil || !bytes.Equal(frame(*got), frame(v)) {
						t.Fatalf("get %T: %v %v", k, got, err)
					}
				}
				extractor := extractors.Identity[any]()
				if tc.name == "document" {
					extractor = extractors.Extract[any]("vector")
				}
				check := func(options a.SimilarityOptions, keys []any, scores []float64) {
					t.Helper()
					rows, err := coherence.Aggregate(ctx, cache, a.SimilaritySearch(extractor, tc.query, 2, options))
					if err != nil || rows == nil || len(*rows) != len(keys) {
						t.Fatalf("search %+v: %v %v", options, rows, err)
					}
					for i, row := range *rows {
						if !reflect.DeepEqual(row.Key, keys[i]) || row.Distance != scores[i] || !bytes.Equal(frame(row.Value), frame(expected[keys[i]])) {
							t.Fatalf("search %+v: row %d: %#v", options, i, row)
						}
					}
				}
				both := []any{int32(1), int64(1)}
				for _, algorithm := range []a.DistanceAlgorithm{a.CosineDistance, a.InnerProductDistance, a.L2SquaredDistance} {
					if tc.name == "byte" && algorithm == a.L2SquaredDistance {
						continue
					}
					score := 1.0
					if algorithm == a.L2SquaredDistance {
						score = 2
					}
					check(a.SimilarityOptions{Algorithm: algorithm, BruteForce: true}, both, []float64{0, score})
				}
				if tc.name != "document" {
					return
				}
				check(a.SimilarityOptions{Filter: filters.Equal(extractors.Extract[string]("text"), "two"), BruteForce: true}, []any{int64(1)}, []float64{1})
				index := extractors.BinaryQuantIndex(extractor)
				if err = coherence.AddIndex(ctx, cache, index, false); err != nil {
					t.Fatal(err)
				}
				check(a.SimilarityOptions{}, both, []float64{0, 1})
				if err = coherence.RemoveIndex(ctx, cache, index); err != nil {
					t.Fatal(err)
				}
				// A dimension error must leave the same session and cache usable.
				_, err = coherence.Aggregate(ctx, cache, a.SimilaritySearch(extractor, pof.FloatVector{1}, 1, a.SimilarityOptions{BruteForce: true}))
				if err == nil || ctx.Err() != nil || session.GetProtocolVersion() == 0 && status.Code(err) != codes.Internal {
					t.Fatalf("unexpected dimension mismatch response on v%d: %v", session.GetProtocolVersion(), err)
				}
				check(a.SimilarityOptions{}, both, []float64{0, 1})
				t.Logf("verified filter, index and post-error search on %s", store)
			})
		}
	}
}
