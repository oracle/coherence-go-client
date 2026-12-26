/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
)

type portableCalls struct{ values map[int32]any }

// Preserve the declared Java widths. Integer inputs are decimal strings so
// even MinInt64 and MaxInt64 never pass through a JSON floating point value.
func portableValue(t *testing.T, call [3]json.RawMessage) any {
	t.Helper()
	switch decodeJSON[string](t, call[0]) {
	case "writeBoolean":
		return decodeJSON[bool](t, call[2])
	case "writeInt":
		return decodeJSON[int32](t, []byte(decodeJSON[string](t, call[2])))
	case "writeLong":
		return decodeJSON[int64](t, []byte(decodeJSON[string](t, call[2])))
	case "writeString":
		return decodeJSON[*string](t, call[2])
	default:
		t.Fatalf("unexpected Java method %s", call[0])
		return nil
	}
}

func TestJavaPortableProperties(t *testing.T) {
	manifest, err := pofvectors.Load()
	if err != nil {
		t.Fatal(err)
	}
	pack := manifest.Portable
	if pack.TypeID != 10003 || pack.Version != 0 || len(pack.Vectors) != 7 {
		t.Fatalf("unexpected portable fixture schema: id=%d version=%d vectors=%d", pack.TypeID, pack.Version, len(pack.Vectors))
	}
	for _, v := range pack.Vectors {
		t.Run(v.ID, func(t *testing.T) {
			var reg Registry
			write := func(w *Writer, sample portableCalls) {
				for _, call := range v.Calls {
					i := decodeJSON[int32](t, call[1])
					w.Write(i, sample.values[i])
				}
			}
			read := func(r *Reader) portableCalls {
				sample := portableCalls{values: make(map[int32]any)}
				for _, call := range v.Calls {
					i := decodeJSON[int32](t, call[1])
					switch portableValue(t, call).(type) {
					case bool:
						sample.values[i] = Read[bool](r, i)
					case int32:
						sample.values[i] = Read[int32](r, i)
					case int64:
						sample.values[i] = Read[int64](r, i)
					case *string:
						var text *string
						if s, ok := ReadOptional[string](r, i); ok {
							text = &s
						}
						sample.values[i] = text
					}
				}
				return sample
			}
			if err := Register(&reg, pack.TypeID, pack.Version, write, read); err != nil {
				t.Fatal(err)
			}
			sample := portableCalls{values: make(map[int32]any)}
			for _, call := range v.Calls {
				sample.values[decodeJSON[int32](t, call[1])] = portableValue(t, call)
			}
			s := NewSerializer[portableCalls](NewCodec(&reg))
			java := fromHex(t, v.FramedHex)
			if frame, err := s.Serialize(sample); err != nil || !bytes.Equal(frame, java) {
				t.Errorf("got %x (%v), want %x", frame, err, java)
			}
			result, err := s.Deserialize(java)
			if err != nil || result == nil {
				t.Fatalf("decode Java frame %x: %v", java, err)
			}
			for i, want := range sample.values {
				if got := result.values[i]; !reflect.DeepEqual(got, want) {
					t.Errorf("property %d: got %v (%T), want %v (%T)", i, got, got, want, want)
				}
			}
		})
	}
}

// Java writeObject(i, null) retains the null tag even for a later property.
// Java writeString(i, null) omits later nulls in a sparse record.
func TestObjectAndStringNulls(t *testing.T) {
	type pair struct{ value any }
	var reg Registry
	if err := Register(&reg, 10004, 0, func(w *Writer, p pair) {
		w.Write(0, p.value)
		w.Write(1, p.value)
	}, func(*Reader) pair { return pair{} }); err != nil {
		t.Fatal(err)
	}
	s := NewSerializer[pair](NewCodec(&reg))
	for _, tc := range []struct {
		value any
		frame string
	}{
		{nil, "15949c01000064016440"},
		{(*string)(nil), "15949c0100006440"},
	} {
		if got, err := s.Serialize(pair{tc.value}); err != nil || !bytes.Equal(got, fromHex(t, tc.frame)) {
			t.Errorf("%T nulls encoded as %x, want %s: %v", tc.value, got, tc.frame, err)
		}
	}
}
