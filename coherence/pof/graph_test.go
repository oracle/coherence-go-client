/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"errors"
	"testing"
)

func TestReferenceBoundaries(t *testing.T) {
	for _, bad := range []string{
		"155f01",                           // bare reference
		"155e",                             // truncated identity
		"155e0064",                         // zero
		"155e0164",                         // wrapped null
		"155e015e01a49c010040",             // nested identity
		"155e02a49c010040",                 // skipped first identity
		"155e01a49c0100005f0240",           // forward reference
		"155e01a49c0100005f0040",           // zero reference
		"155e01a49c0100005e01a49c01004040", // duplicate
		"155e01a49c010000a49c01004040",     // missing identity
		"155e01a49c01004040",               // trailing byte
	} {
		if _, err := NewRawValue(fromHex(t, bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	root := &UserType{TypeID: 10020}
	if _, err := EncodeGraph(nil); err == nil {
		t.Fatal("nil root")
	}
	if _, err := EncodeGraph(&UserType{TypeID: 10}); err == nil {
		t.Fatal("reserved type")
	}
	if _, err := EncodeGraph(&UserType{TypeID: 10020, Fields: []Field{{0, *root}}}); err == nil {
		t.Fatal("untracked child")
	}
	plain, err := Encode(*root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeGraph(plain); err == nil {
		t.Fatal("plain record became a graph")
	}
	root.Fields = []Field{{0, ObjectArray{root, root}}}
	frame, err := EncodeGraph(root)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeGraph(frame)
	if err != nil {
		t.Fatal(err)
	}
	if pair := decoded.Fields[0].Value.(ObjectArray); pair[0] != decoded || pair[1] != decoded {
		t.Fatal("missing array aliases")
	}
	if _, err := Decode(frame); !errors.Is(err, ErrUnsupported) {
		t.Fatal("ordinary decode", err)
	}
	if _, err := NewSerializer[any](nil).Deserialize(frame.Bytes()); !errors.Is(err, ErrUnsupported) {
		t.Fatal("typed decode", err)
	}
	if _, err := frame.WithProperty(nil, 0); err == nil {
		t.Fatal("edited a reference frame")
	}
	if _, err := plain.WithProperty(&frame, 0); err == nil {
		t.Fatal("imported foreign identity table")
	}
	current := root
	for i := 0; i < maxDepth; i++ {
		next := &UserType{TypeID: 10020}
		current.Fields = []Field{{0, next}}
		current = next
	}
	if _, err := EncodeGraph(root); !errors.Is(err, errLimit) {
		t.Fatal("depth", err)
	}
}
