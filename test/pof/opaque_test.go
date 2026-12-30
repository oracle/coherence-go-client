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

//go:embed testdata/opaque.hex
var opaqueFrames string

// The older application knows only property zero. Java verifies each
// edited image against a complete independent serialization.
func TestOpaqueJavaEdits(t *testing.T) {
	type old struct {
		Label     string
		Evolution pof.Evolution
	}
	type item struct{}
	var registry pof.Registry
	if err := pof.Register(&registry, 10012, 0, func(*pof.Writer, item) { t.Fatal("unexpected Item write") }, func(*pof.Reader) item { t.Fatal("unexpected Item read"); return item{} }); err != nil {
		t.Fatal(err)
	}
	if err := pof.RegisterEvolvable(&registry, 10013, 0, 0,
		func(w *pof.Writer, v old) { w.Write(0, v.Label) },
		func(r *pof.Reader) old { return old{Label: pof.Read[string](r, 0)} },
		func(v *old) *pof.Evolution { return &v.Evolution }); err != nil {
		t.Fatal(err)
	}
	serializer := pof.NewSerializer[old](pof.NewCodec(&registry))
	label, err := pof.Encode("edited")
	if err != nil {
		t.Fatal(err)
	}
	var edits []string
	checkFrames(t, opaqueFrames, "06dec579758fb9216fdc7f444a4a34e6b6c2b8850a042716cbd16b85affe52f9", func(kind string, data []byte) {
		input := bytes.Clone(data)
		record, err := serializer.Deserialize(input)
		clear(input)
		if err != nil || record == nil || record.Label != kind {
			t.Fatalf("%s: %v, %v", kind, record, err)
		}
		same, err := serializer.Serialize(*record)
		if err != nil || !bytes.Equal(data, same) {
			t.Fatalf("%s: original %x: %v", kind, same, err)
		}
		record.Label = "edited"
		after, err := serializer.Serialize(*record)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := pof.NewRawValue(data)
		if err != nil {
			t.Fatal(err)
		}
		changed, err := raw.WithProperty(&label, 0)
		if err != nil || !bytes.Equal(changed.Bytes(), after) {
			t.Fatalf("%s: local edit %x vs %x: %v", kind, changed.Bytes(), after, err)
		}
		before := opaqueField(t, raw, 3)
		if !bytes.Equal(before.Bytes(), opaqueField(t, changed, 3).Bytes()) {
			t.Fatalf("%s: changed future field", kind)
		}
		switch kind {
		case "uniform-record", "array", "sparse":
			at := int32(1)
			if kind == "sparse" {
				at = 10
			}
			row := opaqueField(t, raw, 3, at)
			if !bytes.HasPrefix(row.Bytes(), []byte{0x15, 0x9c, 0x9c, 1}) {
				t.Fatalf("%s: missing record tag %x", kind, row.Bytes())
			}
			updated, err := raw.WithProperty(&label, 3, at, 0)
			if err != nil || !bytes.Equal(opaqueField(t, updated, 3, at, 0).Bytes(), label.Bytes()) {
				t.Fatalf("%s: nested edit %v", kind, err)
			}
			if _, err = raw.WithProperty(&label, 3, at); err == nil {
				t.Fatal("replaced uniform record with a string")
			}
		case "uniform-decimal", "amounts":
			decimal := opaqueField(t, raw, 3, 1)
			if !bytes.Equal(decimal.Bytes(), []byte{0x15, 0x49, 0xdd, 5, 2}) {
				t.Fatalf("lost Decimal128 width or scale: %x", decimal.Bytes())
			}
		}
		edits = append(edits, hex.EncodeToString(after))
	})
	if len(edits) != 10 {
		t.Fatal("missing future fields")
	}
	fmt.Println("OPAQUE", strings.Join(edits, " "))
}

func opaqueField(t *testing.T, raw pof.RawValue, path ...int32) pof.RawValue {
	t.Helper()
	field, ok, err := raw.Property(path...)
	if err != nil || !ok {
		t.Fatalf("missing %v: %v", path, err)
	}
	return field
}
