/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	_ "embed"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"testing"
)

//go:embed testdata/references.hex
var references string

func TestJavaRecordReferences(t *testing.T) {
	const digest = "79c0158041b37250acc5d4dba5868d8201b7912a6ded2f379161693d8fd53cbc"
	node := func(name string) *pof.UserType {
		return &pof.UserType{TypeID: 10020, Fields: []pof.Field{{Index: 0, Value: name}, {Index: 1}, {Index: 2}}}
	}
	checkFrames(t, references, digest, func(kind string, expected []byte) {
		t.Run(kind, func(t *testing.T) {
			root, child := node("root"), node("child")
			root.Fields[1].Value, root.Fields[2].Value = child, child
			switch kind {
			case "distinct":
				root.Fields[2].Value = node("child")
			case "self":
				root.Fields[1].Value = root
			case "back":
				child.Fields[2].Value = root
			case "shared":
			default:
				t.Fatal("unknown case")
			}
			frame, err := pof.EncodeGraph(root)
			if err != nil || !bytes.Equal(expected, frame.Bytes()) {
				t.Fatalf("Go to Java %x: %v", frame.Bytes(), err)
			}
			raw := pof.NewSerializer[pof.RawValue](nil)
			forwarded, err := raw.Deserialize(expected)
			if err != nil {
				t.Fatal(err)
			}
			b, err := raw.Serialize(*forwarded)
			if err != nil || !bytes.Equal(expected, b) {
				t.Fatalf("raw %x: %v", b, err)
			}
			read, err := pof.DecodeGraph(*forwarded)
			if err != nil {
				t.Fatal(err)
			}
			left, right := read.Fields[1].Value.(*pof.UserType), read.Fields[2].Value.(*pof.UserType)
			if (left == right) != (kind == "back" || kind == "shared") || (left == read) != (kind == "self") || (left.Fields[2].Value == read) != (kind == "back") {
				t.Fatal("incorrect reference identity")
			}
			encoded, err := pof.EncodeGraph(read)
			if err != nil || !bytes.Equal(expected, encoded.Bytes()) {
				t.Fatalf("round trip %x: %v", encoded.Bytes(), err)
			}
			left.Fields[0].Value = "edited"
			if (right.Fields[0].Value == "edited") != (left == right) {
				t.Fatal("lost reference")
			}
			fresh, err := pof.DecodeGraph(*forwarded)
			if err != nil || fresh == read || fresh.Fields[1].Value.(*pof.UserType).Fields[0].Value == "edited" {
				t.Fatal("shared an identity across reads")
			}
		})
	})
}
