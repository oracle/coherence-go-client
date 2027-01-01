/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package jsonvalue_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	j "github.com/oracle/coherence-go-client/v2/coherence/jsonvalue"
)

func TestEnclosingEncoderBoundary(t *testing.T) {
	for _, value := range []string{"<", ">", "&", "\u2028", "\u2029"} {
		for _, raw := range []string{`{"future":"` + value + `"}`, `{"future":[{"nested":"` + value + `"}]}`} {
			state := capture(t, raw)
			plain, err := j.MergeObject([]byte(`{}`), nil, state, j.Limits{})
			if err != nil || string(plain) != raw {
				t.Fatalf("raw merge changed data: %s %v", plain, err)
			}
			encoded, err := json.Marshal(json.RawMessage(plain))
			if err != nil || string(encoded) == raw || !strings.Contains(string(encoded), `\u`) {
				t.Fatalf("outer encoder control: %s %v", encoded, err)
			}
			if _, err = j.MergeForMarshal([]byte(`{}`), nil, state, j.Limits{}); !errors.Is(err, j.ErrEncoding) {
				t.Fatalf("accepted incompatible encoding for %q: %v", raw, err)
			}
		}
	}
}

func TestEnclosingEncoderCompatibleData(t *testing.T) {
	for _, raw := range []string{
		`{"<":"safe","nested":{"&":"also safe"}}`,
		`{"v":"<>","a":"a&b","u":"` + "\u2028" + `x"}`,
		`{"v":"\u003c","a":["\u003E","\u0026","\u2028","\u2029","\u0061"],"text":"a"}`,
		`{"@class":"opaque.Alias","v":9007199254740993,"null":null}`,
	} {
		state := capture(t, raw)
		if got, err := j.MergeForMarshal([]byte(`{}`), nil, state, j.Limits{}); err != nil || string(got) != raw {
			t.Fatalf("compatible data changed: %s %v", got, err)
		}
	}
	state := capture(t, `{"name":"<","unknown":"safe"}`, "name")
	if _, err := j.MergeForMarshal([]byte(`{"name":"&"}`), []string{"name"}, state, j.Limits{}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.MergeForMarshal([]byte(`{}`), []string{"name"}, state, j.Limits{MaxItems: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.MergeForMarshal([]byte(`{}`), nil, state, j.Limits{}); !errors.Is(err, j.ErrSchema) {
		t.Fatalf("schema bypass: %v", err)
	}
	if _, err := j.MergeForMarshal([]byte(`{}`), []string{"name"}, state, j.Limits{MaxBytes: 4}); !errors.Is(err, j.ErrLimit) {
		t.Fatalf("limit bypass: %v", err)
	}
}

func TestMemberSurrogateIdentity(t *testing.T) {
	for _, name := range []string{`\ud800`, `\udfff`, `\ud800x`, `\ud800\u0041`, `\udfff\ud800`} {
		for _, raw := range []string{`{"` + name + `":1}`, `{"nested":[{"` + name + `":1}]}`} {
			if _, err := j.CaptureObject([]byte(raw), []string{"�"}, j.Limits{}); !errors.Is(err, j.ErrInvalid) {
				t.Fatalf("lossy name admitted: %s %v", raw, err)
			}
			if _, err := j.MergeObject([]byte(raw), []string{"�", "nested"}, j.State{}, j.Limits{}); !errors.Is(err, j.ErrInvalid) {
				t.Fatalf("lossy encoded name admitted: %s %v", raw, err)
			}
		}
	}
	for _, raw := range []string{`{"\ud83d\ude00":1}`, `{"�":1}`, `{"\ufffd":1}`, `{"\\ud800":1}`, `{"nested":{"\ud83d\ude00":1},"opaque":"\ud800"}`} {
		state := capture(t, raw)
		if got, err := j.MergeObject([]byte(`{}`), nil, state, j.Limits{}); err != nil || string(got) != raw {
			t.Fatalf("valid name/token changed: %s %v", got, err)
		}
	}
	if _, err := j.CaptureObject([]byte(`{"�":1,"\ufffd":2}`), nil, j.Limits{}); !errors.Is(err, j.ErrInvalid) {
		t.Fatalf("decoded duplicate admitted: %v", err)
	}
}
