/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package jsonvalue_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	j "github.com/oracle/coherence-go-client/v2/coherence/jsonvalue"
)

func capture(t *testing.T, raw string, names ...string) j.State {
	t.Helper()
	s, err := j.CaptureObject([]byte(raw), names, j.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestRawRetentionAndOwnership(t *testing.T) {
	raw := []byte(` { "name" : "Ada", "future" : 9007199254740993, "decimal":0.1200, "exponent":1e309, "negative":-0, "nullable":null, "child":{"x":[true,null,{"@class":"opaque.Unknown"}]}, "f\u006f\u006f":"bar" } `)
	names := []string{"name", "optional"}
	s, err := j.CaptureObject(raw, names, j.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	clear(raw)
	names[0] = "changed"
	known := []byte(`{"name":"Grace"}`)
	want := `{"name":"Grace","future":9007199254740993,"decimal":0.1200,"exponent":1e309,"negative":-0,"nullable":null,"child":{"x":[true,null,{"@class":"opaque.Unknown"}]},"f\u006f\u006f":"bar"}`
	got, err := j.MergeObject(known, []string{"optional", "name"}, s, j.Limits{})
	if err != nil || string(got) != want {
		t.Fatalf("merge: %s, %v", got, err)
	}
	copyState := s
	clear(got)
	clear(known)
	again, err := j.MergeObject([]byte(`{"name":"Grace"}`), []string{"name", "optional"}, copyState, j.Limits{})
	if err != nil || string(again) != want {
		t.Fatalf("state alias: %s, %v", again, err)
	}
	if bytes.Contains(again, []byte(`"absent"`)) {
		t.Fatal("synthesized an absent member")
	}
}

func TestOriginalPositionsAndMetadata(t *testing.T) {
	s := capture(t, `{"@class":"example.Record","name":"old","@version":7,"removed":1,"character":{"@class":"java.lang.Character","value":"\u0041"},"future":null}`, "name", "removed", "new")
	got, err := j.MergeObject([]byte(`{"new":true,"name":"updated"}`), []string{"name", "removed", "new"}, s, j.Limits{})
	want := `{"@class":"example.Record","name":"updated","@version":7,"character":{"@class":"java.lang.Character","value":"\u0041"},"future":null,"new":true}`
	if err != nil || string(got) != want {
		t.Fatalf("positions: %s %v", got, err)
	}
}

func TestOpaqueAliasesAndEscapedCharacters(t *testing.T) {
	raw := `{"@class":"processor.ConditionalPut","filter":null,"@version":"application data","character":"\u0061","string":"a","nested":{"@class":"unknown.Alias","value":1e309}}`
	s := capture(t, raw)
	got, err := j.MergeObject([]byte(`{}`), nil, s, j.Limits{})
	if err != nil || string(got) != raw {
		t.Fatalf("interpreted opaque members: %s %v", got, err)
	}
}

func TestOwnedOmissionNullAndSchema(t *testing.T) {
	names := []string{"name", "optional"}
	s := capture(t, `{"name":"Ada","optional":"old","future":null}`, names...)
	for _, tc := range []struct{ known, want string }{
		{`{}`, `{"future":null}`},
		{`{"optional":null}`, `{"optional":null,"future":null}`},
		{`{"optional":0,"name":""}`, `{"name":"","optional":0,"future":null}`},
	} {
		got, err := j.MergeObject([]byte(tc.known), names, s, j.Limits{})
		if err != nil || string(got) != tc.want {
			t.Fatalf("%s: %s %v", tc.known, got, err)
		}
	}
	for _, owned := range [][]string{{"name"}, {"name", "different"}, nil} {
		if _, err := j.MergeObject([]byte(`{}`), owned, s, j.Limits{}); !errors.Is(err, j.ErrSchema) {
			t.Fatalf("changed schema %v: %v", owned, err)
		}
	}
	if _, err := j.MergeObject([]byte(`{"unexpected":1}`), names, s, j.Limits{}); !errors.Is(err, j.ErrSchema) {
		t.Fatalf("undeclared encoder member: %v", err)
	}
	if got, err := j.MergeObject([]byte(`{"name":"new"}`), names, j.State{}, j.Limits{}); err != nil || string(got) != `{"name":"new"}` {
		t.Fatalf("new object: %s %v", got, err)
	}
	empty := capture(t, `{"x":1}`)
	if got, err := j.MergeObject([]byte(`{}`), nil, empty, j.Limits{}); err != nil || string(got) != `{"x":1}` {
		t.Fatalf("empty schema: %s %v", got, err)
	}
}

func TestInvalidObjects(t *testing.T) {
	for _, raw := range []string{
		``, `null`, `[]`, `1`, `"object"`, `{`, `{"x":}`, `{"x":01}`, `{"x":NaN}`,
		`{} {}`, `{} true`, `{"x":1,}`, `{"x":1 "y":2}`, `{"x":[1,]}`,
		`{"x":1,"x":2}`, `{"x":1,"\u0078":2}`, `{"child":{"x":1,"x":2}}`,
		`{"child":[{"x":1,"\u0078":2}]}`, "{\"x\":\"\xff\"}",
	} {
		t.Run(raw, func(t *testing.T) {
			if _, err := j.CaptureObject([]byte(raw), nil, j.Limits{}); !errors.Is(err, j.ErrInvalid) {
				t.Fatalf("capture accepted %q: %v", raw, err)
			}
			if _, err := j.MergeObject([]byte(raw), []string{"x", "child"}, j.State{}, j.Limits{}); !errors.Is(err, j.ErrInvalid) {
				t.Fatalf("merge accepted %q: %v", raw, err)
			}
		})
	}
	s := capture(t, `{"a":{"x":1},"b":[{"x":2},{"x":3}]}`)
	if _, err := j.MergeObject([]byte(`{}`), nil, s, j.Limits{}); err != nil {
		t.Fatal("duplicates must be scoped to one object", err)
	}
}

func TestOwnedCaseAndUnicode(t *testing.T) {
	for _, owned := range [][]string{{"x", "x"}, {"Name", "name"}, {"K", "K"}, {"Σ", "ς"}, {"bad\xff"}} {
		if _, err := j.CaptureObject([]byte(`{}`), owned, j.Limits{}); !errors.Is(err, j.ErrInvalid) {
			t.Fatalf("owned %q: %v", owned, err)
		}
	}
	for _, tc := range []struct{ raw, owned string }{
		{`{"Name":1}`, "name"}, {`{"\u212a":1}`, "K"}, {`{"ς":1}`, "Σ"}, {`{"ſ":1}`, "S"},
	} {
		if _, err := j.CaptureObject([]byte(tc.raw), []string{tc.owned}, j.Limits{}); !errors.Is(err, j.ErrInvalid) {
			t.Fatalf("capture case conflict: %v", err)
		}
		if _, err := j.MergeObject([]byte(tc.raw), []string{tc.owned}, j.State{}, j.Limits{}); !errors.Is(err, j.ErrInvalid) {
			t.Fatalf("merge case conflict: %v", err)
		}
	}
	s := capture(t, `{"Name":1,"name":2,"ß":3,"SS":4,"":5}`, "id")
	if got, err := j.MergeObject([]byte(`{}`), []string{"id"}, s, j.Limits{}); err != nil || string(got) != `{"Name":1,"name":2,"ß":3,"SS":4,"":5}` {
		t.Fatalf("unowned names: %s %v", got, err)
	}
	if _, err := j.CaptureObject([]byte(`{}`), []string{"ß", "SS"}, j.Limits{}); err != nil {
		t.Fatal("simple folding must not conflate ß/SS", err)
	}
}

func TestLargeSchemaAndConcurrentCopies(t *testing.T) {
	names := make([]string, 4096)
	for i := range names {
		names[i] = fmt.Sprintf("field%04d", i)
	}
	s, err := j.CaptureObject([]byte(`{"future":1e309}`), names, j.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			copyState := s
			got, err := j.MergeObject([]byte(`{"field0001":null}`), names, copyState, j.Limits{})
			if err != nil || string(got) != `{"future":1e309,"field0001":null}` {
				t.Errorf("copy: %s %v", got, err)
			}
			clear(got)
		})
	}
	wg.Wait()
	if got, err := j.MergeObject([]byte(`{}`), names, s, j.Limits{}); err != nil || string(got) != `{"future":1e309}` {
		t.Fatalf("original: %s %v", got, err)
	}
}

func TestLongTokensAndDefaultIndependence(t *testing.T) {
	value := strings.Repeat("9", 500)
	s := capture(t, `{"wide":`+value+`,"decimal":0.`+value+`}`)
	got, err := j.MergeObject([]byte(`{}`), nil, s, j.Limits{})
	if err != nil || !bytes.Contains(got, []byte(value)) || !json.Valid(got) {
		t.Fatalf("long numeric token: %s %v", got, err)
	}
	limits := j.DefaultLimits()
	limits.MaxBytes = 1
	if _, err := j.CaptureObject([]byte(`{}`), nil, limits); !errors.Is(err, j.ErrLimit) {
		t.Fatal(err)
	}
	if _, err := j.CaptureObject([]byte(`{}`), nil, j.Limits{}); err != nil {
		t.Fatal("defaults shared", err)
	}
}
