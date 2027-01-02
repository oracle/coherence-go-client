/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"math"
	"testing"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/numeric.hex
var numericFrames string

func TestNumericAggregators(t *testing.T) {
	frames := map[string][]byte{}
	checkFrames(t, numericFrames, "908c6557b1fda6002f5b01e6585b15ffd1c933b92261410176d7be8308254c0a", func(name string, data []byte) { frames[name] = data })
	codec := pof.NewCodec(nil)
	id := extractors.Identity[int64]()
	word := extractors.Identity[string]()
	reverse := extractors.Inverse[string]()
	agents := map[string]any{
		"longMin": a.LongMin(id), "longMax": a.LongMax(id), "longSum": a.LongSum(id),
		"doubleMin": a.DoubleMin(id), "doubleMax": a.DoubleMax(id), "doubleSum": a.DoubleSum(id), "doubleAverage": a.DoubleAverage(id),
		"comparableMin": a.ComparableMin(word, reverse), "comparableMax": a.ComparableMax(word, reverse),
	}
	if len(frames) != len(agents)+3 {
		t.Fatal("incomplete numeric fixture coverage")
	}
	for name, agent := range agents {
		wire, err := codec.MarshalControl(agent)
		if err != nil || !bytes.Equal(wire, frames[name]) {
			t.Errorf("%s: %x, want %x, error %v", name, wire, frames[name], err)
		}
		if name == "comparableMin" || name == "comparableMax" {
			continue
		}
		for _, nested := range []any{agent, a.Composite(a.Count(), agent)} {
			if wire, err := json.Marshal(nested); err != nil || !bytes.Contains(wire, []byte(`"parallel":false`)) {
				t.Errorf("JSON %s: %s %v", name, wire, err)
			}
		}
	}
	for name, want := range map[string]int64{"sumResult": 1<<61 + 1, "overflowResult": math.MinInt64} {
		got, err := a.DecodePOFResult(a.LongSum(id), codec, frames[name])
		if err != nil || got == nil || *got != want {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
	got, err := a.DecodePOFResult(a.DoubleAverage(id), codec, frames["averageResult"])
	if err != nil || got == nil || *got != -0.75 {
		t.Fatalf("double average: %v %v", got, err)
	}
	if _, err = a.DecodePOFResult(a.LongSum(id), codec, frames["averageResult"]); err == nil {
		t.Error("LongSum accepted a Double")
	}
	if _, err = a.DecodePOFResult(a.DoubleMax(id), codec, frames["sumResult"]); err == nil {
		t.Error("DoubleMax accepted a Long")
	}
}

func TestNumericControlBoundaries(t *testing.T) {
	codec := pof.NewCodec(nil)
	id := extractors.Identity[int64]()
	for _, agent := range []any{
		a.LongSum[int64](nil), a.DoubleSum(extractors.Identity[uint64]()),
		a.ComparableMin(id, nil), a.ComparableMax(nil, extractors.Safe[int64](true)),
		a.ComparableMin(id, extractors.Inverse[int64](nil)),
	} {
		if _, err := codec.MarshalControl(agent); !errors.Is(err, pof.ErrUnsupported) {
			t.Errorf("POF accepted %T: %v", agent, err)
		}
		if _, err := json.Marshal(agent); !errors.Is(err, pof.ErrUnsupported) {
			t.Errorf("JSON accepted %T: %v", agent, err)
		}
	}
	if !a.SupportsContinuousExtend(a.Count()) || !a.SupportsContinuousExtend(a.LongSum(id)) ||
		a.SupportsContinuousExtend(a.LongMin(id)) || a.SupportsContinuousExtend(a.DoubleSum(id)) || a.SupportsContinuousExtend(a.Sum(id)) {
		t.Fatal("unexpected Extend continuous aggregator set")
	}
	if a.SupportsContinuous(a.LongSum(id)) || a.SupportsContinuous(a.DoubleSum(id)) || a.SupportsContinuous(a.ComparableMax(id, extractors.Safe[int64](true))) {
		t.Fatal("unqualified continuous aggregator")
	}
	if !a.SupportsContinuous(a.Sum(id)) || !a.SupportsContinuous(a.Max(id)) {
		t.Fatal("existing aggregator unavailable")
	}
}
