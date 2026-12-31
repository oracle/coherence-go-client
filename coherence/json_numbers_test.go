/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestJSONNumbers(t *testing.T) {
	opts := SessionOptions{Format: "json"}
	WithJSONNumbers()(&opts)
	s := &Session{sessOpts: &opts}
	frame := func(token string) []byte { return append([]byte{jsonSerializationPrefix}, token...) }
	data := frame(`[9007199254740992,9007199254740993,{"v":[-9223372036854775809,0.1200,1e+10,1,"7",null]}]`)
	want := []any{json.Number("9007199254740992"), json.Number("9007199254740993"), map[string]any{"v": []any{json.Number("-9223372036854775809"), json.Number("0.1200"), json.Number("1e+10"), json.Number("1"), "7", nil}}}
	got, err := processorDecoder[[]any](s)(data)
	if err != nil || got == nil || !reflect.DeepEqual(*got, want) {
		t.Fatalf("nested numbers: %v %v", got, err)
	}
	type record struct {
		Exact   int64
		Dynamic any
		Amount  float64
	}
	typed, err := sessionSerializer[record](s).Deserialize(frame(`{"Exact":9007199254740993,"Dynamic":9007199254740993,"Amount":0.5}`))
	if err != nil || typed == nil || *typed != (record{9007199254740993, json.Number("9007199254740993"), 0.5}) {
		t.Fatalf("typed: %+v %v", typed, err)
	}
	for _, decode := range []func([]byte) (*any, error){processorDecoder[any](s), sessionSerializer[any](s).Deserialize, messageSerializer[any](s).Deserialize} {
		if v, err := decode(frame("null")); v != nil || err != nil {
			t.Fatalf("null: %v %v", v, err)
		}
		for _, bad := range []string{"1 2", "[1", "1x", "", "00"} {
			if got, err := decode(frame(bad)); err == nil || got != nil {
				t.Fatalf("malformed %q: %v %v", bad, got, err)
			}
		}
		if v, err := decode(frame(`{"@class":"math.BigInt","value":"123"}`)); err != nil || v == nil || *v != "123" {
			t.Fatalf("tagged scalar: %v %v", v, err)
		}
	}
	if k, err := sessionKeySerializer[any](s).Deserialize(frame("7")); err != nil || k == nil || *k != float64(7) {
		t.Fatalf("key: %v %v", k, err)
	}
	if v, err := decodeJSON[any](frame("7"), true); err != nil || v == nil || *v != float64(7) {
		t.Fatalf("aggregate: %v %v", v, err)
	}
	if v, err := NewSerializer[any]("json").Deserialize(frame("7")); err != nil || v == nil || *v != float64(7) {
		t.Fatalf("default: %v %v", v, err)
	}
}
