/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"errors"
	"testing"
)

func TestOpaqueDeclarations(t *testing.T) {
	for _, frame := range []string{
		"15463fff0000000000000000000000000000", // RawQuad
		"1556460100000000000000000000000000000000",
		"155647010102", "155648010102", "155649010102", // decimal widths
		"15569c9c010100004e014140", // implicit application type, version zero
		"15589c9c01010140",
		"155a9c9c010240", // empty sparse array with two holes
	} {
		b := fromHex(t, frame)
		v, err := NewRawValue(b)
		if err != nil || !bytes.Equal(v.Bytes(), b) {
			t.Errorf("%s: %v", frame, err)
			continue
		}
		decoded, err := Decode(v)
		if frame[:4] == "1546" || frame[:6] == "155646" {
			if !errors.Is(err, ErrUnsupported) {
				t.Errorf("materialized RawQuad %s: %v", frame, err)
			}
		} else if err != nil {
			t.Errorf("typed declaration %s: %v", frame, err)
		} else if encoded, err := Encode(decoded); err != nil || !bytes.Equal(encoded.Bytes(), b) {
			t.Errorf("declaration %s changed: %v", frame, err)
		}
		for end := 0; end < len(b); end++ {
			if _, err := NewRawValue(b[:end]); err == nil {
				t.Errorf("%s truncated to %d bytes", frame, end)
			}
		}
	}
}

func TestMalformedOpaqueFields(t *testing.T) {
	for _, frame := range []string{
		"15569c9c01014040",                       // negative version
		"15569c9c0101000061006240",               // repeated index
		"15569c9c010100005f0140",                 // reference inside an ordinary record
		"15569c9c010100005e0100004040",           // nested identity
		"15569c9c010100ffffffff0f6140",           // reserved index
		"15569c9c01020040",                       // missing element
		"15569c9c0101004040",                     // trailing data
		"155d9c9c014102004001004002",             // duplicate uniform map key
		"1556470101a101",                         // scale 97
		"155a9c9c010202004040",                   // sparse index outside length
		"15564601ffffffffffffffffffffffffffffff", // 15 bytes
		"15560000",                               // a zero declaration must not turn into tagged slots
	} {
		data := fromHex(t, frame)
		if _, err := NewRawValue(data); err == nil {
			t.Errorf("accepted %s", frame)
		}
		record := append(fromHex(t, "15929c010302"), data[1:]...)
		if _, err := accountCodec(t).Deserialize(append(record, 0x40)); err == nil {
			t.Errorf("accepted malformed future field %s", frame)
		}
	}
}

func TestOpaqueRecordBudget(t *testing.T) {
	// The outer record, its owner, a future sparse array and the single
	// nested field consume four slots in addition to the logical length.
	b := appendPacked(fromHex(t, "15929c0103004e03416461025a9c9c01"), maxItems-4)
	b = append(b, fromHex(t, "00000061404040")...)
	s := accountCodec(t)
	a, err := s.Deserialize(b)
	if err != nil {
		t.Fatal(err)
	}
	if same, err := s.Serialize(*a); err != nil || !bytes.Equal(b, same) {
		t.Fatalf("full budget: %v", err)
	}
	a.Balance = 1
	if _, err = s.Serialize(*a); !errors.Is(err, errLimit) {
		t.Fatalf("typed overflow: %v", err)
	}
	raw, err := NewRawValue(b)
	if err != nil {
		t.Fatal(err)
	}
	x := editFrame(t, int64(1))
	if _, err = raw.WithProperty(&x, 2, 0, 1); !errors.Is(err, errLimit) {
		t.Fatalf("nested overflow: %v", err)
	}

	// A uniform item costs a nesting level even without its own tag.
	deep := fromHex(t, "15569c9c01010000")
	for range maxDepth - 2 {
		deep = append(deep, 0x55, 1)
	}
	if _, err = NewRawValue(append(deep, 0x61, 0x40)); !errors.Is(err, errLimit) {
		t.Fatalf("depth overflow: %v", err)
	}
}
