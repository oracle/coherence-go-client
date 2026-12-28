/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// BetweenFixtures.java from coherence-py-client@e6913df9e08d97d747658b97d7145fb405fc33ab.
//
//go:embed testdata/between.hex
var betweenFrames []byte

// ComparatorFixtures.java from coherence-js-client@efae14cfc366fe8e8cd0bc9081b38365fd058dec.
//
//go:embed testdata/comparator.hex
var comparatorFrames []byte

func (p *restartProxy) indexControl(extractor, comparator []byte, sorted bool) error {
	if len(comparator) == 0 {
		return p.checkControl(extractor)
	}
	if !sorted {
		return errors.New("ordered index missing sorted flag")
	}
	return p.checkControl(comparator)
}

func TestJavaQueryOrders(t *testing.T) {
	if fmt.Sprintf("%x", sha256.Sum256(betweenFrames)) != "03491fa8297185ef6d7e82e9dc0580a99ed07f9422d5e22a7496d7829fec38aa" ||
		fmt.Sprintf("%x", sha256.Sum256(comparatorFrames)) != "b00aa56fcce63b75860096316f7f9f6f4e5d8ef03887ddc7a6defc3d0b304bb5" {
		t.Fatal("query fixture digest mismatch")
	}
	frames := map[string][]byte{}
	// The supplemental "chain" is a comparator, the original is an extractor.
	for _, pack := range [][]byte{controlFrames, comparatorFrames, betweenFrames} {
		for line := range strings.Lines(string(pack)) {
			name, data, _ := strings.Cut(strings.TrimSpace(line), " ")
			frames[name] = aggregateHex(t, data)
		}
	}
	id := extractors.Identity[int32]()
	ranges := map[string]filters.Filter{
		"inclusive": filters.Between(id, 1, 3),
		"exclusive": filters.BetweenExclusive(id, 1, 3),
		"lowerOnly": filters.BetweenWithBounds(id, 1, 3, true, false),
		"upperOnly": filters.BetweenWithBounds(id, 1, 3, false, true),
		"long":      filters.Between(extractors.Identity[int64](), 1, 3),
	}
	balance := extractors.By(extractors.Extract[int64]("balance"))
	owner := extractors.By(extractors.Extract[string]("owner"))
	secondary := extractors.Inverse(owner)
	parts := []extractors.Comparator[any]{balance, secondary}
	chain := extractors.ChainedComparator(parts...)
	clear(parts)
	orders := map[string]extractors.Comparator[any]{
		"safe": extractors.Safe[any](true), "safeLast": extractors.Safe[any](false),
		"safeExtract": extractors.SafeWith(balance, true), "inverse": extractors.Inverse(balance), "extractorComparator": balance,
		"descending": extractors.Inverse[any](), "safeExtractLast": extractors.SafeWith(balance, false),
		"nestedProperty": extractors.By(extractors.Extract[int64]("account.balance")),
		"one":            extractors.ChainedComparator(balance), "chain": chain,
		"chainAscending": extractors.ChainedComparator(balance, owner),
		"inverseChain":   extractors.Inverse(chain), "safeChain": extractors.SafeWith(chain, true),
		"nestedChain": extractors.ChainedComparator(extractors.SafeWith(balance, true), extractors.ChainedComparator(secondary)),
	}
	for name, cmp := range orders {
		data, err := json.Marshal(cmp)
		if err != nil || strings.Count(string(data), "{") != strings.Count(string(data), `{"@class":`) {
			t.Fatalf("JSON metadata order %s: %s %v", name, data, err)
		}
		if strings.HasSuffix(name, "Last") && !strings.Contains(string(data), `"nullFirst":false`) {
			t.Fatalf("missing explicit null order: %s", data)
		}
	}
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprint("v", protocol), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			addr, _, proxy := startProxy(t, "127.0.0.1:0", protocol, 0)
			s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithScope("pof"))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			m, err := coherence.GetNamedMap[string, int32](s, "orders")
			if err != nil {
				t.Fatal(err)
			}
			for name, f := range ranges {
				proxy.controls <- frames[name]
				for k, err := range coherence.StreamKeys(ctx, m, f) {
					t.Fatalf("%s: %v, %v", name, k, err)
				}
				if len(proxy.controls) != 0 {
					t.Fatal("missing bounds request", name)
				}
			}
			for name, cmp := range orders {
				proxy.controls <- frames[name]
				if err := coherence.AddIndexWithComparator(ctx, m, extractors.Identity[any](), cmp); err != nil || len(proxy.controls) != 0 {
					t.Fatalf("index %s: %v", name, err)
				}
				proxy.controls <- frames[name]
				for row := range coherence.EntrySetFilterWithComparator(ctx, m, nil, cmp) {
					t.Fatalf("entry order %s: %+v", name, row)
				}
				if len(proxy.controls) != 0 {
					t.Fatal("missing entry request", name)
				}
				proxy.controls <- frames[name]
				for row := range coherence.ValuesFilterWithComparator(ctx, m, nil, cmp) {
					t.Fatalf("value order %s: %+v", name, row)
				}
				if len(proxy.controls) != 0 {
					t.Fatal("missing value request", name)
				}
			}
		})
	}
}

func TestInvalidQueryOrders(t *testing.T) {
	codec := pof.NewCodec(nil)
	for _, o := range []extractors.Comparator[any]{
		extractors.By(extractors.Key[string]()), extractors.By(extractors.Pof[int64](1)), extractors.By(extractors.Multi("a,b")),
		extractors.By(extractors.Chain[int32](extractors.Key[string](), extractors.Extract[int32]("length()"))),
		extractors.By(extractors.Extract[int32]("a..b")), extractors.By(extractors.Extract[string]("")),
		extractors.ChainedComparator[any](), extractors.ChainedComparator(extractors.Safe[any](true), nil),
		extractors.SafeWith[any](nil, true), extractors.Inverse[any](nil), extractors.Inverse[any](badComparator{}),
	} {
		if _, err := codec.MarshalControl(o); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("accepted %T: %v", o, err)
		}
		if _, err := json.Marshal(o); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("JSON accepted %T: %v", o, err)
		}
	}
	deep := extractors.Safe[any](false)
	for range 65 {
		deep = extractors.Inverse(deep)
	}
	if _, err := codec.MarshalControl(deep); err == nil {
		t.Fatal("accepted deep comparator")
	}
}
