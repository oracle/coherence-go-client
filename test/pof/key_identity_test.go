/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

//go:embed testdata/key-identity.hex
var keyIdentityFrames []byte

func identityFrames(t *testing.T) map[string][]byte {
	t.Helper()
	if digest := fmt.Sprintf("%x", sha256.Sum256(keyIdentityFrames)); digest != "015784ca6c36a8c14d99c155240dd6a758c7460c83ae6c073dcdad87826df6e2" {
		t.Fatalf("key identity digest: %s", digest)
	}
	frames := map[string][]byte{}
	for _, line := range strings.Split(strings.TrimSpace(string(keyIdentityFrames)), "\n") {
		name, data, _ := strings.Cut(line, " ")
		frame, err := hex.DecodeString(data)
		if err != nil {
			t.Fatal(err)
		}
		frames[name] = frame
	}
	return frames
}

func keyRegistry(t *testing.T, write func(*pof.Writer, compositeKey)) *pof.Registry {
	t.Helper()
	var reg pof.Registry
	if err := pof.Register(&reg, 10001, 0, write, readComposite); err != nil {
		t.Fatal(err)
	}
	return &reg
}

// SimpleQueryResult 936, field zero is the unframed key, two the value.
func searchRow(key, value []byte) []byte {
	return slices.Concat([]byte{0xa8, 0x0e, 0, 0}, key[1:], []byte{2}, value, []byte{0x40})
}

func TestSearchResultKeyIdentity(t *testing.T) {
	codec := pof.NewCodec(keyRegistry(t, writeComposite))
	frames := identityFrames(t)
	results := pof.NewSerializer[any](codec)
	good := searchRow(frames["primitive1"], frames["boxed1"][1:])
	data := append([]byte{0x15}, good...)
	key := compositeKey{"west", 1}
	row, err := pof.NewSerializer[pof.QueryResult](codec).DeserializeResult(data)
	if err != nil || row == nil || row.Key != key || row.Value != key {
		t.Fatalf("canonical key with compatible value: %+v, %v", row, err)
	}
	for _, name := range []string{"boxed0", "boxed1", "boxednull"} {
		bad := searchRow(frames[name], []byte{0x64})
		list := slices.Concat([]byte{0x15, 0x55, 2}, good, bad)
		if got, err := results.DeserializeResult(list); got != nil || !errors.Is(err, pof.ErrUnsupported) {
			t.Errorf("noncanonical %s in search results: %v, %v", name, got, err)
		}
	}
}

func writeBoxedComposite(w *pof.Writer, k compositeKey) {
	w.Write(0, k.Tenant)
	w.WriteObject(1, k.ID)
}

func TestJavaKeyIdentity(t *testing.T) {
	frames := identityFrames(t)
	primitive := pof.NewCodec(keyRegistry(t, writeComposite))
	boxed := pof.NewCodec(keyRegistry(t, writeBoxedComposite))
	for _, tc := range []struct {
		name, other string
		codec       *pof.Codec
	}{{"primitive", "boxed", primitive}, {"boxed", "primitive", boxed}} {
		t.Run(tc.name, func(t *testing.T) {
			keys := pof.NewKeySerializer[compositeKey](tc.codec)
			values := pof.NewSerializer[compositeKey](tc.codec)
			for _, n := range []int64{0, 1, 42, 1<<53 + 1} {
				k := compositeKey{"west", n}
				want := frames[fmt.Sprint(tc.name, n)]
				other := frames[fmt.Sprint(tc.other, n)]
				data, err := keys.Serialize(k)
				if err != nil || !slices.Equal(data, want) {
					t.Fatalf("%d: %x want %x: %v", n, data, want, err)
				}
				if got, err := keys.Deserialize(want); err != nil || got == nil || *got != k {
					t.Fatalf("%d: %v %v", n, got, err)
				}
				if value, err := values.Deserialize(other); err != nil || value == nil || *value != k {
					t.Fatalf("compatible value %d: %v %v", n, value, err)
				}
				got, err := keys.Deserialize(other)
				if n <= 1 {
					if got != nil || !errors.Is(err, pof.ErrUnsupported) {
						t.Fatalf("accepted alternate key %d: %v %v", n, got, err)
					}
				} else if err != nil || got == nil || *got != k {
					t.Fatalf("shared key %d: %v %v", n, got, err)
				}
			}
			if got, err := keys.Deserialize(frames["boxednull"]); got != nil || !errors.Is(err, pof.ErrUnsupported) {
				t.Fatalf("null became zero: %v %v", got, err)
			}
		})
	}
}

func TestLossyControlKeys(t *testing.T) {
	codec := pof.NewCodec(keyRegistry(t, func(w *pof.Writer, k compositeKey) { w.Write(0, k.Tenant) }))
	bad := compositeKey{"west", 1}
	for _, control := range []any{
		filters.InKeySet(filters.Always(), bad),
		processors.ConditionalPutAll(filters.Always(), map[compositeKey]string{bad: "value"}),
	} {
		if data, err := codec.MarshalControl(control); data != nil || !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("lossy %T: %x %v", control, data, err)
		}
	}
}
