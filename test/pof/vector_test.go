/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

// VectorFixtures.java at coherence-py-client@745790e35cf7c0006464419aa7be488d26b08fad.
//
//go:embed testdata/vectors.hex
var vectorFrames []byte

func (p *restartProxy) AddIndex(_ context.Context, req *v0.AddIndexRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, p.indexControl(req.Extractor, req.Comparator, req.Sorted)
}

func TestJavaVectorControls(t *testing.T) {
	if digest := fmt.Sprintf("%x", sha256.Sum256(vectorFrames)); digest != "dfa95c1005fe58f8231c5270a18ce2eb7ec19a5fd7d9d8dafd49005165baea5b" {
		t.Fatalf("vector fixture digest %s", digest)
	}
	frames := map[string][]byte{}
	for _, line := range strings.Split(strings.TrimSpace(string(vectorFrames)), "\n") {
		name, hex, _ := strings.Cut(line, " ")
		frame := aggregateHex(t, hex)
		frames[name] = frame
		raw, err := pof.NewRawValue(frame)
		if err != nil || !bytes.Equal(raw.Bytes(), frame) {
			t.Fatalf("raw %s: %v", name, err)
		}
	}
	f := pof.FloatVector{1, -.5, 0}
	b := pof.ByteVector{1, -128, 127}
	bits := pof.BitVector{1, 128, 127, 0, 0, 0, 0, 255, 1}
	doc := pof.DocumentChunk{Text: "example", Vector: f, Metadata: map[string]any{"title": "abc", "page": int32(7)}}
	values := map[string]any{"float": f, "byte": b, "bits": bits, "zeroBits": pof.BitVector{0}, "document": doc, "plain": pof.DocumentChunk{Text: "plain"}, "empty": pof.DocumentChunk{}}
	s := pof.NewSerializer[any](nil)
	for name, v := range values {
		got, err := s.Serialize(v)
		if err != nil || !bytes.Equal(got, frames[name]) {
			t.Fatalf("%s encoded %x, %v", name, got, err)
		}
		read, err := s.Deserialize(got)
		if err != nil || read == nil {
			t.Fatalf("%s decode: %v", name, err)
		}
		clear(got)
		again, err := s.Serialize(*read)
		if err != nil || !bytes.Equal(again, frames[name]) {
			t.Fatalf("%s re-encoded %x: %v", name, again, err)
		}
		if _, err = json.Marshal(v); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("%s leaked into JSON: %v", name, err)
		}
	}
	rows := []pof.QueryResult{
		{Key: int32(1), Value: f}, {Key: int64(1), Distance: 0.125, Value: doc}, {Key: "s", Distance: 2, Value: b},
	}
	for name, want := range map[string]pof.QueryResult{"zero": rows[0], "fraction": rows[1], "integral": rows[2], "null": {Key: "s", Distance: -1}} {
		got, err := pof.NewSerializer[pof.QueryResult](nil).DeserializeResult(frames[name])
		if err != nil || got == nil || !reflect.DeepEqual(*got, want) {
			t.Fatalf("%s: %v %v", name, got, err)
		}
		if _, err = s.Deserialize(frames[name]); err == nil {
			t.Fatal("query result decoded as cache value")
		}
	}
	get := extractors.Extract[any]("vector")
	id := extractors.Identity[any]()
	eq := filters.Equal(extractors.Extract[string]("text"), "example")
	indexes := map[string]extractors.ValueExtractor[any, any]{
		"index":         extractors.BinaryQuantIndex(get, 4),
		"identityIndex": extractors.BinaryQuantIndex(id),
	}
	searches := map[string]a.Aggregator[[]pof.QueryResult]{
		"cosine":      a.SimilaritySearch(get, f, 2),
		"inner":       a.SimilaritySearch(id, b, 25, a.SimilarityOptions{Algorithm: a.InnerProductDistance, BruteForce: true}),
		"l2":          a.SimilaritySearch(get, f, 3, a.SimilarityOptions{Algorithm: a.L2SquaredDistance, Filter: filters.Always()}),
		"bitSearch":   a.SimilaritySearch(id, bits, 1),
		"alwaysBrute": a.SimilaritySearch(get, f, 2, a.SimilarityOptions{Filter: filters.Always(), BruteForce: true}),
		"filtered":    a.SimilaritySearch(get, f, 2, a.SimilarityOptions{Filter: eq, BruteForce: true}),
		"plainFilter": a.SimilaritySearch(get, f, 2, a.SimilarityOptions{Filter: eq}),
		"brute":       a.SimilaritySearch(get, f, 2, a.SimilarityOptions{BruteForce: true}),
	}
	if len(frames) != len(values)+len(indexes)+len(searches)+5 {
		t.Fatal("missing vector coverage")
	}
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprint("v", protocol), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			addr, _, proxy := startProxy(t, "127.0.0.1:0", protocol, 0)
			session, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithScope("pof"))
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			m, err := coherence.GetNamedMap[any, any](session, "vectors")
			if err != nil {
				t.Fatal(err)
			}
			checkUnsupportedVectors(t, ctx, m)
			for name, idx := range indexes {
				proxy.controls <- frames[name]
				if err = coherence.AddIndex(ctx, m, idx, false); err != nil {
					t.Fatal(err)
				}
				proxy.controls <- frames[name]
				if err = coherence.RemoveIndex(ctx, m, idx); err != nil {
					t.Fatal(err)
				}
			}
			for name, search := range searches {
				proxy.controls <- frames[name]
				// Exercise the Java list response and shorter result sets within k.
				want := rows[:1]
				reply := append([]byte{0x15, 0x55, 1}, frames["zero"][1:]...)
				if name == "inner" || name == "l2" {
					reply, want = frames["results"], rows
				}
				proxy.aggregates <- reply
				got, err := coherence.Aggregate(ctx, m, search)
				if err != nil || got == nil || !reflect.DeepEqual(*got, want) {
					t.Fatalf("%s: %v %v", name, got, err)
				}
			}
		})
	}
}

func checkUnsupportedVectors(t *testing.T, ctx context.Context, m coherence.NamedMap[any, any]) {
	t.Helper()
	f := pof.FloatVector{1}
	id := extractors.Identity[any]()
	for _, idx := range []extractors.ValueExtractor[any, any]{
		extractors.BinaryQuantIndex(id, 0), extractors.BinaryQuantIndex(extractors.Extract[any]("x,y")), extractors.BinaryQuantIndex(id, 2, 3),
	} {
		if err := coherence.AddIndex(ctx, m, idx, false); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("index: %v", err)
		}
		if err := coherence.RemoveIndex(ctx, m, idx); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("remove index: %v", err)
		}
	}
	for _, query := range []a.Aggregator[[]pof.QueryResult]{
		a.SimilaritySearch(id, f, 0), a.SimilaritySearch(id, f, -1),
		a.SimilaritySearch(id, f, 1, a.SimilarityOptions{Algorithm: 12}),
		a.SimilaritySearch(id, f, 1, a.SimilarityOptions{Filter: filters.InKeySet(filters.Always(), "a")}),
		a.SimilaritySearch(id, f, 1, a.SimilarityOptions{Filter: filters.NewEventFilterFromFilter(filters.Always())}),
		a.SimilaritySearch(id, pof.ByteVector{1}, 1, a.SimilarityOptions{Algorithm: a.L2SquaredDistance}),
		a.SimilaritySearch(extractors.Multi("a,b"), f, 1),
		a.SimilaritySearch(id, nil, 1), a.SimilaritySearch(id, pof.BitVector{0}, 1),
	} {
		if _, err := coherence.Aggregate(ctx, m, query); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("query: %v", err)
		}
	}
	if _, err := m.Put(ctx, f, int32(7)); !errors.Is(err, pof.ErrUnsupported) {
		t.Fatalf("vector key: %v", err)
	}
}

func TestVectorValidation(t *testing.T) {
	s := pof.NewSerializer[any](nil)
	for _, v := range []any{
		pof.FloatVector{}, pof.FloatVector{float32(math.NaN())}, pof.FloatVector{float32(math.Inf(1))},
		pof.ByteVector{}, make(pof.FloatVector, 65535), make(pof.BitVector, 65536*8+1),
		pof.DocumentChunk{Vector: pof.FloatVector{}},
		pof.DocumentChunk{Metadata: map[string]any{"bad": func() {}}},
	} {
		if _, err := s.Serialize(v); err == nil {
			t.Fatalf("accepted %T", v)
		}
	}
	for _, hex := range []string{
		"15a70e0000584b013f800040", "15a70e0000584b017f80000040", "15a20e0000584b010040", "15a70e0000584b003f40",
		"15a40e0000410240", "15b70e010064014e00025b0040", "15a80e000064026440", "15a80e00004101014e0161026440",
		"15a80e0000410140", "15a80e0000410101457ff0000000000000026440", "15a70e0000584b0040", "15a40e0000584b0040",
		"15b70e000064014e00025b0141016440", "15b70e000064014e00025b024e0161644e01616440",
	} {
		if got, err := s.DeserializeResult(aggregateHex(t, hex)); err == nil || got != nil {
			t.Fatalf("accepted invalid %s: %v", hex, got)
		}
	}
	// Verify that Java BitSet padding is removed, retaining low zeros.
	bits := pof.BitVector{0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0}
	frame, err := s.Serialize(bits)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pof.NewSerializer[pof.BitVector](nil).Deserialize(frame)
	if err != nil || got == nil || !slices.Equal(*got, bits[:2]) {
		t.Fatalf("bits %v: %v", got, err)
	}
	for i := range frame {
		if _, err = pof.NewRawValue(frame[:i]); err == nil {
			t.Fatalf("truncated raw word %x", frame[:i])
		}
	}
}

func TestVectorResultBindings(t *testing.T) {
	var registry pof.Registry
	if err := pof.Register(&registry, 10001, 0, writeComposite, readComposite); err != nil {
		t.Fatal(err)
	}
	codec := pof.NewCodec(&registry)
	s := pof.NewSerializer[any](codec)
	key := compositeKey{"west", 1<<53 + 1}
	doc := pof.DocumentChunk{Text: "hello", Vector: pof.FloatVector{.5}, Metadata: map[string]any{"owner": key, "id": int64(1), "empty": nil, "active": false}}
	rawKey, err := s.Serialize(key)
	if err != nil {
		t.Fatal(err)
	}
	rawDoc, err := s.Serialize(doc)
	if err != nil {
		t.Fatal(err)
	}
	// SimpleQueryResult fields 0 and 2, with omitted distance.
	frame := slices.Concat([]byte{0x15, 0xa8, 0x0e, 0, 0}, rawKey[1:], []byte{2}, rawDoc[1:], []byte{0x40})
	row, err := pof.NewSerializer[pof.QueryResult](codec).DeserializeResult(frame)
	if err != nil || row == nil || !reflect.DeepEqual(*row, pof.QueryResult{Key: key, Value: doc}) {
		t.Fatalf("registered result: %+v, %v", row, err)
	}
	if _, err := pof.NewSerializer[any](nil).DeserializeResult(frame); !errors.Is(err, pof.ErrUnsupported) {
		t.Fatalf("unexpected missing schema error: %v", err)
	}
	// A bad second result must fail the entire result set.
	search := a.SimilaritySearch(extractors.Extract[pof.FloatVector]("vector"), pof.FloatVector{1}, 2)
	list := slices.Concat([]byte{0x15, 0x55, 2}, frame[1:], []byte{0x41, 0x01})
	if got, err := a.DecodePOFResult(search, codec, list); err == nil || got != nil {
		t.Fatalf("partial result: %v, %v", got, err)
	}
	for _, control := range []any{search, extractors.BinaryQuantIndex(extractors.Identity[any]())} {
		if _, err := json.Marshal(control); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("JSON control %T: %v", control, err)
		}
	}
}
