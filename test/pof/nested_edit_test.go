/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	_ "embed"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/nested-edit.hex
var nestedEditCases string

// Java's Row class has no corresponding Go type or registration. Each
// intermediate frame must retain the other fields and all container tags.
func TestNestedJavaEdits(t *testing.T) {
	images := make(map[string]pof.RawValue)
	checkFrames(t, nestedEditCases, "1252f87caf1c62d57a466a16d7616080412c8c9f58d3adb896e6722cdac2fa9f", func(name string, b []byte) {
		v, err := pof.NewRawValue(b)
		if err != nil {
			t.Fatal(err)
		}
		images[name] = v
	})
	before, after := images["before"], images["after"]
	// Apply and reverse the edits, using only slots from the other image.
	paths := [][]int32{{1, 0}, {1, 1, 1, 1}, {1, 1, 2, 2}, {1, 1, 2, 7}}
	edit := func(src, dst pof.RawValue) {
		t.Helper()
		for _, path := range paths {
			v, present, err := dst.Property(path...)
			if err != nil {
				t.Fatal(path, err)
			}
			var replacement *pof.RawValue
			if present {
				replacement = &v
			}
			src, err = src.WithProperty(replacement, path...)
			if err != nil {
				t.Fatal(path, err)
			}
		}
		if !bytes.Equal(src.Bytes(), dst.Bytes()) {
			t.Fatalf("edited %x, Java emitted %x", src.Bytes(), dst.Bytes())
		}
	}
	edit(before, after)
	edit(after, before)
}
