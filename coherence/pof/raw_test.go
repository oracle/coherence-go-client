/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"

	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
)

func TestRawValueFrames(t *testing.T) {
	pack, err := pofvectors.Load()
	if err != nil {
		t.Fatal(err)
	}
	var registry Registry
	if err := Register(&registry, 10001, 0,
		func(*Writer, customerKey) { t.Fatal("application writer called") },
		func(*Reader) customerKey { t.Fatal("application reader called"); return customerKey{} }); err != nil {
		t.Fatal(err)
	}
	reader := NewSerializer[RawValue](NewCodec(&registry))
	writer := NewSerializer[RawValue](nil)
	for _, v := range pack.Vectors {
		t.Run(v.ID, func(t *testing.T) {
			want := fromHex(t, v.FramedHex)
			input := bytes.Clone(want)
			raw, err := reader.Deserialize(input)
			if err != nil || raw == nil {
				t.Fatalf("raw read: %v, %v", raw, err)
			}
			clear(input)
			clear(raw.Bytes())
			data, err := writer.Serialize(*raw)
			if err != nil || !bytes.Equal(data, want) {
				t.Fatalf("forwarded %x, want %x: %v", data, want, err)
			}
			clear(data)
			if !bytes.Equal(raw.Bytes(), want) {
				t.Fatal("serializer exposed owned bytes")
			}
		})
	}
	if got, err := reader.Deserialize(nil); got != nil || err != nil {
		t.Fatalf("absent value: %v, %v", got, err)
	}
	for _, v := range pack.Invalid {
		if _, err := NewRawValue(fromHex(t, v.FramedHex)); err == nil {
			t.Errorf("accepted %s", v.ID)
		}
	}
}

func TestRawValueBoundaries(t *testing.T) {
	// A complete, unknown type ID can be relayed even without its codec.
	frame := fromHex(t, "15929c0102004e0341646101422a024e0345555240")
	raw, err := NewRawValue(frame)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewSerializer[any](nil).Deserialize(frame); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("unexpected typed decode: %v", err)
	}
	if _, err := NewSerializer[any](nil).Serialize(raw); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("untyped frame injection: %v", err)
	}
	var registry Registry
	if err := Register(&registry, 10003, 0, func(*Writer, RawValue) {}, func(*Reader) RawValue { return RawValue{} }); err == nil {
		t.Fatal("registered RawValue as a portable struct")
	}
	octets := NewSerializer[[]byte](nil)
	encoded, err := octets.Serialize(frame)
	if err != nil || bytes.Equal(encoded, frame) {
		t.Fatalf("octets: %x %v", encoded, err)
	}
	if decoded, err := octets.Deserialize(encoded); err != nil || decoded == nil || !bytes.Equal(*decoded, frame) {
		t.Fatalf("octet round trip: %v, %v", decoded, err)
	}
	if _, err := NewSerializer[RawValue](nil).Serialize(RawValue{}); err == nil {
		t.Fatal("accepted zero RawValue")
	}
	if _, err := json.Marshal(raw); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("JSON write: %v", err)
	}
	if err := json.Unmarshal([]byte("{}"), &raw); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("JSON read: %v", err)
	}
	for _, bad := range [][]byte{
		nil, {0x0d, 1, 0x15, 0x41, 1}, {0x15, 0x41, 1, 2}, {0x15, 0x4e, 1, 0xff},
		// Truncated, malformed, surrogate and supplementary Java char encodings.
		{0x15, 0x4d, 0xc2}, {0x15, 0x4d, 0x80}, {0x15, 0x4d, 0xed, 0xa0, 0x80},
		{0x15, 0x4d, 0xf0, 0x9f, 0xa5, 0x81},
		{0x15, 0x58, 0x41, 1}, {0x15, 0x55, 1, 0x41}, {0x15, 0x5b, 1, 0x41, 0, 0x41},
		append([]byte{fmtExt}, bytes.Repeat([]byte{0x55, 1}, maxDepth)...),
		append([]byte{fmtExt}, make([]byte, maxBytes+1)...),
	} {
		if _, err := NewRawValue(bad); err == nil {
			t.Errorf("accepted invalid frame of length %d", len(bad))
		}
	}
}
