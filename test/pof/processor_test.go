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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
)

// ProcessorFixtures.java at coherence-py-client@22cb3099ddfb419274f14eaa0e8188048c7885dd.
//
//go:embed testdata/processors.hex
var processorFrames []byte

func processorVectors(t *testing.T) map[string][]byte {
	t.Helper()
	if digest := fmt.Sprintf("%x", sha256.Sum256(processorFrames)); digest != "c6344fe1c1ab04111f74588a5f8d3a8fbe1a7762b9556cb03eeeeb6ec16abbe9" {
		t.Fatalf("processor fixture digest %s", digest)
	}
	frames := map[string][]byte{}
	for _, line := range strings.Split(strings.TrimSpace(string(processorFrames)), "\n") {
		name, value, _ := strings.Cut(line, " ")
		var err error
		frames[name], err = hex.DecodeString(value)
		if err != nil {
			t.Fatal(err)
		}
	}
	return frames
}

func (proxy *restartProxy) InvokeAll(req *v0.InvokeAllRequest, stream v0.NamedCacheService_InvokeAllServer) error {
	if err := proxy.checkControl(req.Processor); err != nil {
		return err
	}
	select {
	case plan := <-proxy.invokes:
		if err := stream.Send(&v0.Entry{Key: updateFor("pof").Key, Value: plan.projection}); err != nil {
			return err
		}
		if plan.reject {
			return errors.New("invoke rejected")
		}
		return nil
	default:
		return errors.New("unexpected bulk invocation")
	}
}

func TestJavaProcessors(t *testing.T) {
	frames := processorVectors(t)
	always, never := filters.Always(), filters.Never()
	extract := p.ExtractWith(extractors.Identity[any]())
	item := processorItem{7, 1}
	cases := map[string]p.Processor{
		"put":            p.ConditionalPut(always, int64(1)),
		"putNull":        p.ConditionalPutReturning[any](never, nil),
		"putAll":         p.ConditionalPutAll(always, map[any]any{int32(1): int64(0), int64(1): false}),
		"remove":         p.ConditionalRemove(always),
		"removePrevious": p.ConditionalRemove(never, true),
		"conditional":    extract.When(never),
		"composite":      extract.AndThen(p.ConditionalPut(always, false)),
		"nop":            p.Nop(), "preload": p.Preload(), "touch": p.Touch(),
		"update":         p.Update("score", int32(0)),
		"updateNested":   p.Update[any]("nested.score", nil),
		"increment":      p.Increment("score", int32(0)),
		"multiply":       p.Multiply("score", int64(1), true),
		"property":       p.IncrementWith(p.PropertyManipulator{Name: "Score"}, int32(1), true),
		"isProperty":     p.MultiplyWith(p.PropertyManipulator{Name: "Score", UseIsPrefix: true}, 2.5),
		"incrementValue": p.Increment("", int32(1)),
		"versioned":      p.VersionedPut(item, false, false),
		"insert":         p.VersionedPut(item, true, true),
		"versionedAll":   p.VersionedPutAll(map[string]processorItem{"a": item}, true, false),
	}
	if len(cases)+1 != len(frames) {
		t.Fatal("incomplete processor coverage")
	}
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprint("v", protocol), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			addr, _, proxy := startProxy(t, "127.0.0.1:0", protocol, 0)
			s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithScope("pof"), coherence.WithPOFRegistry(processorRegistry(t)))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			m, err := coherence.GetNamedMap[string, int64](s, "processors")
			if err != nil {
				t.Fatal(err)
			}
			checkUnsupportedProcessors(t, ctx, m)
			for name, proc := range cases {
				// Keep the heterogeneous Java vector for opaque results. The two
				// steps in the composite require exactly two results.
				reply := frames["results"]
				want := []any{int32(1), int64(2), nil, false}
				if name == "composite" {
					rejectExtraResults(t, ctx, m, proxy, proc, frames)
					reply = []byte{0x15, 0x57, 2, 0x42, 2, 0x64}
					want = []any{int64(2), nil}
				}
				proxy.controls <- frames[name]
				proxy.invokes <- scriptedInvoke{projection: reply}
				result, err := coherence.Invoke[string, int64, []any](ctx, m, "a", proc)
				if err != nil || result == nil || !reflect.DeepEqual(*result, want) {
					t.Fatalf("%s single: %v, %v", name, result, err)
				}
				proxy.controls <- frames[name]
				proxy.invokes <- scriptedInvoke{projection: reply}
				ch := coherence.InvokeAllKeys[string, int64, []any](ctx, m, []string{"a"}, proc)
				row := <-ch
				if row == nil || row.Err != nil || row.Key != "a" || !reflect.DeepEqual(row.Value, want) || <-ch != nil {
					t.Fatalf("%s bulk: %+v", name, row)
				}
			}
			// A partial stream can contain committed updates before the terminal error.
			proxy.controls <- frames["incrementValue"]
			proxy.invokes <- scriptedInvoke{projection: []byte{0x15, 0x41, 2}, reject: true}
			ch := coherence.InvokeAllKeys[string, int64, int32](ctx, m, []string{"a", "b"}, cases["incrementValue"])
			if row := <-ch; row == nil || row.Key != "a" || row.Value != 2 || row.Err != nil {
				t.Fatalf("missing partial row: %+v", row)
			}
			if row := <-ch; row == nil || row.Err == nil || !strings.Contains(row.Err.Error(), "invoke rejected") || <-ch != nil {
				t.Fatalf("lost terminal error: %+v", row)
			}
			proxy.controls <- frames["touch"]
			proxy.invokes <- scriptedInvoke{projection: []byte{}}
			v, err := coherence.Invoke[string, int64, any](ctx, m, "a", p.Touch())
			if v != nil || err != nil {
				t.Fatalf("post-error touch: %v %v", v, err)
			}
		})
	}
}

// The fixed Java sample has four results. It is well-formed POF but does
// not match the two-child request. Neither API may publish the extra rows.
func rejectExtraResults(t *testing.T, ctx context.Context, m coherence.NamedMap[string, int64], proxy *restartProxy, proc p.Processor, frames map[string][]byte) {
	t.Helper()
	prepare := func() {
		proxy.controls <- frames["composite"]
		proxy.invokes <- scriptedInvoke{projection: frames["results"]}
	}
	prepare()
	result, err := coherence.Invoke[string, int64, []any](ctx, m, "a", proc)
	if result != nil || err == nil || !strings.Contains(err.Error(), "expected 2 processor results, got 4") {
		t.Fatalf("unexpected single result or error: %v, %v", result, err)
	}
	prepare()
	ch := coherence.InvokeAllKeys[string, int64, []any](ctx, m, []string{"a"}, proc)
	row := <-ch
	if row == nil || row.Err == nil || !strings.Contains(row.Err.Error(), "expected 2 processor results, got 4") || row.Value != nil || <-ch != nil {
		t.Fatalf("unexpected bulk result or error: %+v", row)
	}
}

func checkUnsupportedProcessors(t *testing.T, ctx context.Context, m coherence.NamedMap[string, int64]) {
	t.Helper()
	always := filters.Always()
	for _, bad := range []p.Processor{
		p.Nop().AndThen(p.InvokeMutator("setScore", int32(1))),
		p.InvokeAccessor("getScore").When(always),
		p.Nop().When(filters.NewEventFilterFromFilter(always)),
		p.Nop().When(nil), p.Nop().AndThen(nil),
		p.Increment("score", uint32(1)), p.Multiply("", complex(1, 1)),
		p.IncrementWith(p.PropertyManipulator{Name: "getScore()"}, 1),
		p.Update("score", func() {}), p.Update("setScore()", 1), p.Update("nested..score", 1),
		p.ConditionalPut(always, []any{p.Touch()}),
		p.ConditionalPutAll(always, map[any]any{nil: "bad"}),
		p.ConditionalPutAll(always, map[any]int{1: 1, int32(1): 2}),
		p.VersionedPut(int32(7), true, true), p.VersionedPutAll(map[string]any{"a": processorItem{7, 1}, "b": int32(2)}, true, false),
	} {
		_, err := coherence.Invoke[string, int64, any](ctx, m, "a", bad)
		if !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("expected local rejection for %T, got %v", bad, err)
		}
		ch := coherence.InvokeAllKeys[string, int64, any](ctx, m, []string{"a"}, bad)
		if row := <-ch; row == nil || !errors.Is(row.Err, pof.ErrUnsupported) || <-ch != nil {
			t.Fatalf("expected local bulk rejection for %T, got %+v", bad, row)
		}
	}
}

func TestProcessorOperandsAndResults(t *testing.T) {
	// A registered portable type is not necessarily Java Versionable.
	reg := new(pof.Registry)
	err := pof.Register(reg, 10005, 0,
		func(w *pof.Writer, item processorItem) { w.Write(0, item.Score); w.Write(1, item.Version) },
		func(r *pof.Reader) processorItem { return processorItem{pof.Read[int32](r, 0), pof.Read[int32](r, 1)} })
	if err != nil {
		t.Fatal(err)
	}
	item := processorItem{7, 1}
	c := pof.NewCodec(reg)
	if _, err := c.MarshalControl(p.ConditionalPut(filters.Always(), item)); err != nil {
		t.Fatal(err)
	}
	for _, proc := range []p.Processor{
		p.VersionedPut(item, true, true),
		p.VersionedPutAll(map[string]processorItem{"a": item}, true, true),
	} {
		if _, err := c.MarshalControl(proc); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("plain registration allowed %T: %v", proc, err)
		}
	}

	s := pof.NewSerializer[any](c)
	array := processorVectors(t)["results"]
	want := pof.ObjectArray{int32(1), int64(2), nil, false}
	value, err := s.Deserialize(array)
	if err != nil || value == nil || !reflect.DeepEqual(*value, want) {
		t.Fatalf("ordinary array %v: %v", value, err)
	}
	result, err := s.DeserializeResult(array)
	if err != nil || result == nil || !reflect.DeepEqual(*result, pof.ResultArray(want)) {
		t.Fatalf("processor array %v: %v", result, err)
	}
	for _, bad := range [][]byte{array[:len(array)-1], append(array, 0), {0x15, 0x57, 1, 0x01, 0, 0x40}} {
		if got, err := s.DeserializeResult(bad); got != nil || err == nil {
			t.Fatalf("accepted invalid or unregistered result %x: %v, %v", bad, got, err)
		}
	}
	n, err := pof.NewSerializer[int64](c).DeserializeResult([]byte{0x15, 0x6a})
	if err != nil || n == nil || *n != 1 {
		t.Fatalf("compact Long: %v, %v", n, err)
	}
	null := []byte{0x15, 0x64}
	for _, frame := range [][]byte{nil, null} {
		if v, err := s.DeserializeResult(frame); err != nil || v != nil {
			t.Fatalf("typed null %x: %v, %v", frame, v, err)
		}
	}
	raw, err := pof.NewSerializer[pof.RawValue](c).DeserializeResult(null)
	if err != nil || raw == nil || !reflect.DeepEqual(raw.Bytes(), null) {
		t.Fatalf("raw null: %v, %v", raw, err)
	}
}

func TestProcessorJSONManipulator(t *testing.T) {
	// The original property builder still emits a composite updater.
	for _, tc := range []struct {
		proc p.Processor
		want string
	}{
		{p.Increment("score", 1), "extractor.CompositeUpdater"},
		{p.MultiplyWith(p.PropertyManipulator{Name: "Score", UseIsPrefix: true}, 2), "processor.PropertyManipulator"},
	} {
		b, err := json.Marshal(tc.proc)
		if err != nil {
			t.Fatal(err)
		}
		var fields struct {
			Manipulator map[string]any
		}
		if err := json.Unmarshal(b, &fields); err != nil {
			t.Fatal(err)
		}
		m := fields.Manipulator
		if m["@class"] != tc.want || (tc.want == "processor.PropertyManipulator" && (m["name"] != "Score" || m["useIsPrefix"] != true)) {
			t.Fatalf("unexpected manipulator: %s", b)
		}
	}
}

func TestNumericJSONOperands(t *testing.T) {
	for _, property := range []string{"", "score"} {
		for field, processor := range map[string]p.Processor{
			"increment":  p.Increment(property, int32(0)),
			"multiplier": p.Multiply(property, int32(0)),
		} {
			frame, err := json.Marshal(processor)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err = json.Unmarshal(frame, &fields); err != nil {
				t.Fatal(err)
			}
			_, has := fields["manipulator"]
			if has != (property != "") || string(fields[field]) != "0" {
				t.Fatalf("unexpected %s for property %q in %s", field, property, frame)
			}
		}
	}
}
