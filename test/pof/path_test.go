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
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofcontrol"
)

// PathFixtures.java at coherence-js-client@3580107ffecc5dbe49b16119d1bd92275e1ac099.
//
//go:embed testdata/paths.hex
var pathFrames []byte

// Use the actual index request for each differently typed extractor.
type pathIndex func(context.Context, coherence.NamedMap[string, int64]) error

func pathRequest[E any](e extractors.ValueExtractor[any, E]) pathIndex {
	return func(ctx context.Context, m coherence.NamedMap[string, int64]) error {
		return coherence.RemoveIndex(ctx, m, e)
	}
}

func TestJavaPathControls(t *testing.T) {
	if digest := fmt.Sprintf("%x", sha256.Sum256(pathFrames)); digest != "d37ce5bfa4bd81815dfcf21ca850b33d8d6a5d35e8abcabd1f49aabcce590b09" {
		t.Fatalf("path fixture digest %s", digest)
	}
	frames := map[string][]byte{}
	for line := range strings.Lines(string(pathFrames)) {
		name, wire, _ := strings.Cut(strings.TrimSpace(line), " ")
		frames[name] = aggregateHex(t, wire)
	}
	nested := []int32{0, 1}
	key := extractors.Key[int64]()
	owner := extractors.Pof[string](0)
	balance := extractors.Pof[int64](1)
	id := balance.FromKey()
	parts := []any{id, owner, balance}
	projection := extractors.MultiOf(parts...)
	update := processors.NewPofUpdater(1)
	inner := processors.NewPofUpdater(nested...)
	zero := processors.NewPofUpdater(0)
	controls := map[string]any{
		"pathZero": ctl.NewPath([]int32{0}), "pathNested": ctl.NewPath(nested),
		"updaterZero": zero, "updaterNested": inner,
	}
	indexes := map[string]pathIndex{
		"zero":       pathRequest(extractors.Pof[any](0)),
		"nested":     pathRequest(extractors.Pof[any](nested...)),
		"owner":      pathRequest(owner),
		"short":      pathRequest(extractors.Pof[int16](1)),
		"integer":    pathRequest(extractors.Pof[int32](1)),
		"long":       pathRequest(balance),
		"float":      pathRequest(extractors.Pof[float32](1)),
		"double":     pathRequest(extractors.Pof[float64](1)),
		"boolean":    pathRequest(extractors.Pof[bool](1)),
		"octet":      pathRequest(extractors.Pof[pof.Octet](1)),
		"binary":     pathRequest(extractors.Pof[pof.Binary](1)),
		"nestedLong": pathRequest(extractors.Pof[int64](nested...)),
		"key":        pathRequest(extractors.Key(key)),
		"keyTenant":  pathRequest(extractors.Key(extractors.Extract[string]("tenant"))),
		"keyId":      pathRequest(id),
		"keyZero":    pathRequest(extractors.Key(extractors.Pof[any](0))),
		"keyNested":  pathRequest(extractors.Pof[int32](nested...).FromKey()),
	}
	filtersByName := map[string]filters.Filter{
		"keyFilter":     filters.Equal(key, 1),
		"idFilter":      filters.Equal(id, 9007199254740993),
		"balanceFilter": filters.Greater(balance, 41),
	}
	procs := map[string]processors.Processor{
		"extractKey":    processors.ExtractWith(key),
		"extractOwner":  processors.ExtractWith(owner),
		"projection":    processors.ExtractWith(projection),
		"updateBalance": update.Update(int64(43)),
		"updateNested":  inner.Update(int64(43)),
		"updateZero":    update.Update(int32(0)),
		"updateNull":    zero.Update(nil),
	}
	nested[0] = -1
	clear(parts)
	if len(controls)+len(indexes)+len(filtersByName)+len(procs) != len(frames) {
		t.Fatal("incomplete path coverage")
	}
	for name, c := range controls {
		got, err := pof.NewCodec(nil).MarshalControl(c)
		if err != nil || !bytes.Equal(got, frames[name]) {
			t.Fatalf("%s: %x, %v", name, got, err)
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
			m, err := coherence.GetNamedMap[string, int64](s, "paths")
			if err != nil {
				t.Fatal(err)
			}
			if err = coherence.RemoveIndex(ctx, m, extractors.Pof[int64](-1)); !errors.Is(err, pof.ErrUnsupported) {
				t.Fatalf("invalid index: %v", err)
			}
			if _, err = coherence.Invoke[string, int64, bool](ctx, m, "a", processors.NewPofUpdater().Update(nil)); !errors.Is(err, pof.ErrUnsupported) {
				t.Fatalf("invalid updater: %v", err)
			}
			for name, request := range indexes {
				proxy.controls <- frames[name]
				if err = request(ctx, m); err != nil || len(proxy.controls) != 0 {
					t.Fatalf("%s: %v", name, err)
				}
			}
			for name, f := range filtersByName {
				proxy.controls <- frames[name]
				for row := range m.KeySetFilter(ctx, f) {
					t.Fatalf("%s: unexpected row %+v", name, row)
				}
				if len(proxy.controls) != 0 {
					t.Fatal("missing filter", name)
				}
			}
			for name, proc := range procs {
				proxy.controls <- frames[name]
				proxy.invokes <- scriptedInvoke{projection: []byte{0x15, 0x41, 1}}
				v, err := coherence.Invoke[string, int64, int32](ctx, m, "a", proc)
				if err != nil || v == nil || *v != 1 || len(proxy.controls) != 0 {
					t.Fatalf("%s: %v %v", name, v, err)
				}
			}
		})
	}
}

func TestPathBoundaries(t *testing.T) {
	codec := pof.NewCodec(nil)
	last := make([]int32, 64)
	last[63] = math.MaxInt32 - 1
	owner := extractors.Pof[string](0)
	length := extractors.Extract[int32]("length()")
	for _, good := range []any{
		extractors.Pof[any](last...), processors.NewPofUpdater(last...),
		extractors.Chain[int32](owner, length), extractors.Chain[int32](extractors.Key[string](), length),
	} {
		if _, err := codec.MarshalControl(good); err != nil {
			t.Fatalf("%T: %v", good, err)
		}
	}
	unsupported := func(c any) {
		t.Helper()
		if _, err := codec.MarshalControl(c); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("accepted %T: %v", c, err)
		}
	}
	for _, path := range [][]int32{nil, {0, -1}, {math.MaxInt32}, make([]int32, 65)} {
		unsupported(extractors.Pof[int64](path...))
		unsupported(processors.NewPofUpdater(path...).Update(nil))
	}
	for _, c := range []any{
		extractors.Pof[int](1), extractors.Pof[[]byte](1), extractors.Pof[complex64](1),
		extractors.Key(extractors.Extract[string]("")), extractors.Key(owner, owner),
		extractors.Key(extractors.MultiOf(owner)), extractors.Key(extractors.Chain[int32](owner, length)),
		extractors.MultiOf(), extractors.MultiOf(1), extractors.Chain[int32](),
		extractors.Chain[int32](length, owner), extractors.Chain[string](length, extractors.Key[string]()),
		extractors.Chain[any](length, extractors.MultiOf(owner)),
	} {
		unsupported(c)
	}
	for _, c := range []any{owner, filters.Equal(owner.FromKey(), "Ada"), processors.NewPofUpdater(0).Update(nil).When(filters.Always()), processors.ExtractWith(extractors.MultiOf(owner))} {
		if _, err := json.Marshal(c); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("JSON accepted %T: %v", c, err)
		}
	}
}
