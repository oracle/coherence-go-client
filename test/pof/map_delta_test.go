/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	_ "embed"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/map-deltas.hex
var mapDeltas string

// Java independently constructs all four ordered maps and computes
// deltas. Both compressors must reproduce each frame byte for byte.
func TestJavaMapDeltas(t *testing.T) {
	lines := strings.Fields(mapDeltas)
	if len(lines) != 7 {
		t.Fatal("missing Java controls")
	}
	decode := func(token string) []byte {
		raw, err := hex.DecodeString(token)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	encode := func(value any) pof.RawValue {
		frame, err := pof.Encode(value)
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}
	current, err := pof.NewRawValue(decode(lines[0]))
	if err != nil {
		t.Fatal(err)
	}
	var patches []string
	for i, token := range lines[1:4] {
		want := decode(token)
		delta := decode(lines[i+4])
		java, err := current.ApplyDelta(delta)
		if err != nil || !bytes.Equal(java.Bytes(), want) {
			t.Fatalf("Java delta %d: %v", i, err)
		}
		var updated pof.RawValue
		switch i {
		case 0:
			updated, err = current.InsertMapValue(encode("extra"), encode(nil))
		case 1:
			updated, err = current.WithMapValue(encode("second"), encode(int64(43)))
		case 2:
			updated, err = current.WithoutMapKey(encode("second"))
		}
		if err != nil || !bytes.Equal(updated.Bytes(), want) {
			t.Fatalf("edit %d: %v", i, err)
		}
		patch, err := current.ExtractDelta(updated)
		if err != nil {
			t.Fatal(err)
		}
		patches = append(patches, hex.EncodeToString(patch))
		current, err = current.ApplyDelta(patch)
		if err != nil || !bytes.Equal(current.Bytes(), want) {
			t.Fatalf("Go delta %d: %v", i, err)
		}
	}
	fmt.Println("MAP-DELTAS", strings.Join(patches, " "))
}
