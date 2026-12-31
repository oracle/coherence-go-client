/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package jsonresult

import (
	"encoding/json"
	"math/big"
	"reflect"
	"testing"
)

type custom struct{ Value any }

func (c *custom) UnmarshalJSON(_ []byte) error { c.Value = json.Number("1"); return nil }

func TestStructuredNumbers(t *testing.T) {
	type record struct {
		V      *any
		N      int64
		List   []any
		Tagged map[string]any
		Custom custom
	}
	const raw = `[{"x":{"V":-9007199254740993,"N":9007199254740993,"List":[9007199254740991,9007199254740992,-9007199254740992,1.5,2e3,null,{"field":9007199254740993}],"Tagged":{"big":{"@class":"math.BigInt","value":"11"},"dec":{"@class":"math.BigDec","value":"0.5"}},"Custom":true}}]`
	var result [1]map[string]record
	if err := Decode([]byte(raw), &result); err != nil {
		t.Fatal(err)
	}
	x := result[0]["x"]
	if x.V == nil || *x.V != json.Number("-9007199254740993") || x.N != 9007199254740993 || x.Custom.Value != json.Number("1") {
		t.Fatalf("record %#v", x)
	}
	want := []any{float64(9007199254740991), json.Number("9007199254740992"), json.Number("-9007199254740992"), 1.5, 2e3, nil, map[string]any{"field": json.Number("9007199254740993")}}
	if !reflect.DeepEqual(x.List, want) || !reflect.DeepEqual(x.Tagged, map[string]any{"big": *big.NewInt(11), "dec": *big.NewRat(1, 2)}) {
		t.Fatalf("values %#v", x)
	}
	for _, bad := range []string{`[{"x":{"List":[{"@class":"math.BigDec","value":"no"}]}}]`, `[{"x":{"V":1e500}}]`, raw + "null"} {
		var v [1]map[string]record
		if err := Decode([]byte(bad), &v); err == nil {
			t.Error("accepted", bad)
		}
	}
}
