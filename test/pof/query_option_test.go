/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"testing"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/query-options.hex
var optionFrames string

func TestQueryOptionFrames(t *testing.T) {
	codec := pof.NewCodec(nil)
	owner, currency := extractors.Extract[string]("owner"), extractors.Extract[string]("currency")
	reverse := extractors.Inverse[string]()
	controls := map[string]any{
		"natural": extractors.Compare[int32](owner, currency),
		"reverse": extractors.Compare[int32](owner, currency, reverse),
		"top":     a.TopValuesBy(extractors.Identity[string](), reverse, 3),
		"group":   a.GroupByMulti(a.Count(), owner, currency),
	}
	for name, n := range map[string]int{"partitions0": 0, "partitions3": 3, "partitions8": 8, "partitions257": 257} {
		ids := make([]int, n)
		for i := range ids {
			ids[n-1-i] = i * 63 % 257
		}
		controls[name] = filters.InPartitions(nil, 257, ids...)
		clear(ids)
	}
	checkFrames(t, optionFrames, "773170b74ab2ffdbedf144ec130b6101e97a12f74cf7c7045557071fba9a8ea1", func(name string, data []byte) {
		switch name {
		case "entries", "keys", "values":
			// Negative controls. Java EntryComparator needs a Map.Entry.
			// Passing it to a value comparator endpoint failed on both protocols.
			return
		}
		got, err := codec.MarshalControl(controls[name])
		if err != nil || !bytes.Equal(got, data) {
			t.Errorf("%s: %x, want %x, error %v", name, got, data, err)
		}
		delete(controls, name)
	})
	if len(controls) != 0 {
		t.Errorf("missing Java controls %v", controls)
	}
}

func TestQueryOptionBoundaries(t *testing.T) {
	codec := pof.NewCodec(nil)
	id := extractors.Identity[string]()
	bad := extractors.By(extractors.Key[string]())
	for _, invalid := range []any{
		extractors.Compare[int32](id, extractors.Key[string]()),
		extractors.Compare[int32](id, id, nil),
		a.GroupByMulti(a.Count(), id), a.GroupByMulti(a.Count(), id, nil),
		a.TopValuesBy(id, nil, 1), a.TopValuesBy(id, extractors.Safe[string](true), 0),
		a.TopValuesBy(extractors.Identity[any](), bad, 1),
		filters.InPartitions(nil, 0), filters.InPartitions(nil, 65536), filters.InPartitions(nil, 2, -1),
		filters.InPartitions(nil, 2, 2), filters.InPartitions(nil, 2, 1, 1),
		filters.InPartitions(filters.Always().AssociatedWith("a"), 257, 1),
	} {
		if _, err := codec.MarshalControl(invalid); err == nil {
			t.Errorf("POF accepted %T", invalid)
		}
		if _, err := json.Marshal(invalid); err == nil {
			t.Errorf("JSON accepted %T", invalid)
		}
	}
	selected := filters.InPartitions(nil, 64, 63)
	wire, err := json.Marshal(selected)
	if err != nil || !bytes.Contains(wire, []byte(`"bits":[-9223372036854775808]`)) || !bytes.Contains(wire, []byte(`"tailMask":-1`)) {
		t.Errorf("partition high bit: %s %v", wire, err)
	}
	if _, err = filters.QueryScope(filters.Always().And(selected)); err == nil || !filters.IsQueryOnly(selected) {
		t.Error("expected outermost query restriction")
	}
	if _, err = codec.MarshalControl(filters.Always().And(selected)); err == nil {
		t.Error("POF accepted nested partition filter")
	}
	var groups a.TupleGroups[int64]
	if err = json.Unmarshal([]byte(`{"entries":[{"key":[9007199254740993,null],"value":2}]}`), &groups); err != nil || groups.Entries[0].Key[0] != json.Number("9007199254740993") {
		t.Fatalf("lossy tuple key: %#v, %v", groups, err)
	}
}
