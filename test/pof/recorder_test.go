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
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/recorder.hex
var recorderData []byte

func recorderFrames(t *testing.T) map[string][]byte {
	t.Helper()
	if fmt.Sprintf("%x", sha256.Sum256(recorderData)) != "37556e510f673ee81c42695c5056835150dc5934385ffaa136eecb1aae4c8b08" {
		t.Fatal("unexpected Java QueryRecorder fixtures")
	}
	frames := make(map[string][]byte)
	for _, line := range strings.Split(strings.TrimSpace(string(recorderData)), "\n") {
		name, value, _ := strings.Cut(line, " ")
		frames[name] = aggregateHex(t, value)
	}
	return frames
}

func TestJavaRecorderFixtures(t *testing.T) {
	f := recorderFrames(t)
	codec := pof.NewCodec(nil)
	for name, aggr := range map[string]any{"explain": a.Record(), "trace": a.Record(a.Trace)} {
		if got, err := codec.MarshalControl(aggr); err != nil || !bytes.Equal(got, f[name]) {
			t.Fatalf("%s: %x %v", name, got, err)
		}
	}
	read := func(name string) *pof.QueryRecord {
		t.Helper()
		plan, err := pof.NewSerializer[pof.QueryRecord](codec).DeserializeResult(f[name])
		if err != nil || plan == nil {
			t.Fatalf("%s: %v", name, err)
		}
		return plan
	}
	if r := read("empty"); r.Type.Enum != a.Trace || len(r.Results) != 0 {
		t.Fatalf("empty: %+v", r)
	}
	if p := read("none").Results[0].PartitionSet; p.PartitionCount != 257 || len(p.Partitions()) != 0 {
		t.Fatalf("none: %+v", p)
	}
	full := read("explainAll")
	all := full.Results[0].PartitionSet.Partitions()
	if full.Type.Enum != a.Explain || len(all) != 257 || all[0] != 0 || all[256] != 256 {
		t.Fatalf("all: %v", all)
	}
	s := full.Results[0].Steps[0]
	lookup := s.IndexLookupRecords[0]
	if s.Filter != "GreaterFilter" || s.Efficiency != 101 || s.KeySetSizePre != 10 || s.KeySetSizePost != 4 || s.DurationMillis != -1 ||
		lookup.Extractor != "balance" || lookup.Index == nil || *lookup.Index != "Simple: Footprint=128B, Size=3" || !lookup.Ordered {
		t.Fatalf("EXPLAIN: %+v", s)
	}
	mixed := read("traceMixed")
	first, second := mixed.Results[0], mixed.Results[1]
	ids := first.PartitionSet.Partitions()
	if !slices.Equal(ids, []int{0, 63, 128, 256}) {
		t.Fatal(ids)
	}
	union := append(ids, second.PartitionSet.Partitions()...)
	slices.Sort(union)
	if !slices.Equal(all, union) {
		t.Fatal(union)
	}
	l, scan := first.Steps[0], first.Steps[1]
	if l.IndexLookupRecords[0] != (pof.IndexLookupRecord{Extractor: "balance"}) || l.KeySetSizePre != 3 || l.KeySetSizePost != 3 ||
		scan.KeySetSizePre != 3 || scan.KeySetSizePost != 1 || len(scan.IndexLookupRecords) != 0 ||
		second.Steps[0].KeySetSizePost != 2 || second.Steps[0].DurationMillis != 1<<34 {
		t.Fatalf("TRACE: %+v", mixed)
	}
	n := read("nested").Results[0].Steps[0]
	if n.Filter != "AndFilter" || n.KeySetSizePost != 0 || len(n.SubSteps) != 2 ||
		n.SubSteps[0].Filter != "GreaterFilter" || n.SubSteps[0].KeySetSizePost != 4 ||
		n.SubSteps[1].Filter != "EqualsFilter" || n.SubSteps[1].KeySetSizePost != 0 {
		t.Fatalf("nested: %+v", n)
	}
}

func TestRecorderRequests(t *testing.T) {
	frames := recorderFrames(t)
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
			m, err := coherence.GetNamedMap[string, int64](session, "recorder")
			if err != nil {
				t.Fatal(err)
			}
			for _, keys := range [][]string{nil, {}, {"k"}} {
				if _, err = coherence.AggregateKeys(ctx, m, keys, a.Record()); !errors.Is(err, pof.ErrUnsupported) {
					t.Fatalf("explicit keys: %v", err)
				}
			}
			for _, bad := range []a.Aggregator[pof.QueryRecord]{a.Record("OTHER"), a.Record(a.Trace, a.Trace), a.Priority(0, 0, 0, a.Record())} {
				if _, err = coherence.Aggregate(ctx, m, bad); !errors.Is(err, pof.ErrUnsupported) {
					t.Fatalf("invalid recorder: %v", err)
				}
			}
			for _, bad := range []string{"explainAll", "trace", "missing"} {
				proxy.controls <- frames["trace"]
				proxy.aggregates <- frames[bad]
				if _, err = coherence.AggregateFilter(ctx, m, filters.Always(), a.Record(a.Trace)); err == nil {
					t.Fatalf("accepted %q as TRACE", bad)
				}
			}
			proxy.controls <- frames["trace"]
			proxy.aggregates <- frames["traceMixed"]
			r, err := coherence.AggregateFilter(ctx, m, filters.Always(), a.Record(a.Trace))
			if err != nil || r == nil || len(r.Results) != 2 || r.Results[0].Steps[1].KeySetSizePost != 1 {
				t.Fatalf("TRACE: %+v %v", r, err)
			}
			proxy.controls <- frames["trace"]
			proxy.aggregates <- frames["traceMixed"]
			old, err := coherence.Aggregate(ctx, m, a.QueryRecorder(a.Trace))
			if err != nil || old == nil {
				t.Fatalf("map: %v", err)
			}
			part := (*old)["results"].([]any)[0].(map[string]any)
			word := part["partitionSet"].(map[string]any)["bits"].([]any)[0]
			if word != int64(-1<<63+1) {
				t.Fatalf("lost partition 0 or 63: %v", word)
			}
		})
	}
}
