/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package jsonvalue_test

import (
	"errors"
	"testing"

	j "github.com/oracle/coherence-go-client/v2/coherence/jsonvalue"
)

func TestLimits(t *testing.T) {
	for _, tc := range []struct {
		name, raw string
		owned     []string
		limits    j.Limits
		want      error
	}{
		{"exact bytes", `{}`, nil, j.Limits{MaxBytes: 2}, nil},
		{"bytes", `{}`, nil, j.Limits{MaxBytes: 1}, j.ErrLimit},
		{"whitespace bytes", ` {} `, nil, j.Limits{MaxBytes: 3}, j.ErrLimit},
		{"schema bytes", `{}`, []string{"long"}, j.Limits{MaxBytes: 7}, j.ErrLimit},
		{"schema items", `{}`, []string{"a", "b"}, j.Limits{MaxItems: 1}, j.ErrLimit},
		{"root depth", `{"a":1}`, nil, j.Limits{MaxDepth: 1}, nil},
		{"nested depth", `{"a":[{}]}`, nil, j.Limits{MaxDepth: 2}, j.ErrLimit},
		{"exact depth", `{"a":[{}]}`, nil, j.Limits{MaxDepth: 3}, nil},
		{"array items", `{"a":[1,2,3]}`, nil, j.Limits{MaxItems: 3}, j.ErrLimit},
		{"exact items", `{"a":[1,2,3]}`, nil, j.Limits{MaxItems: 4}, nil},
		{"owned items counted", `{"a":[1,2,3]}`, []string{"a"}, j.Limits{MaxItems: 3}, j.ErrLimit},
		{"negative bytes", `{}`, nil, j.Limits{MaxBytes: -1}, j.ErrInvalid},
		{"negative depth", `{}`, nil, j.Limits{MaxDepth: -1}, j.ErrInvalid},
		{"negative items", `{}`, nil, j.Limits{MaxItems: -1}, j.ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := j.CaptureObject([]byte(tc.raw), tc.owned, tc.limits)
			if !errors.Is(err, tc.want) {
				t.Fatalf("%v, want %v", err, tc.want)
			}
		})
	}
	s := capture(t, `{"future":[3,4]}`, "known")
	if _, err := j.MergeObject([]byte(`{"known":[1,2]}`), []string{"known"}, s, j.Limits{MaxItems: 5}); !errors.Is(err, j.ErrLimit) {
		t.Fatalf("combined items: %v", err)
	}
	if _, err := j.MergeObject([]byte(`{"known":[1,2]}`), []string{"known"}, s, j.Limits{MaxItems: 6}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.MergeObject([]byte(`{"known":[1,2]}`), []string{"known"}, s, j.Limits{MaxBytes: 24}); !errors.Is(err, j.ErrLimit) {
		t.Fatalf("combined bytes: %v", err)
	}
	if _, err := j.MergeObject([]byte(`{}`), []string{"known"}, s, j.Limits{MaxDepth: 1}); !errors.Is(err, j.ErrLimit) {
		t.Fatalf("tightened retained depth: %v", err)
	}
	if _, err := j.MergeObject([]byte(`{}`), []string{"known"}, s, j.Limits{MaxBytes: 12}); !errors.Is(err, j.ErrLimit) {
		t.Fatalf("tightened retained bytes: %v", err)
	}
	// Old owned values are gone, so their depth/items must not be charged to
	// the new result after omission. Unknown siblings retain their own costs.
	s = capture(t, `{"known":[[[1,2,3]]],"future":1}`, "known")
	if got, err := j.MergeObject([]byte(`{}`), []string{"known"}, s, j.Limits{MaxDepth: 1, MaxItems: 1}); err != nil || string(got) != `{"future":1}` {
		t.Fatalf("discarded owned cost: %s %v", got, err)
	}
}
