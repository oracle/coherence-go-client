/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"testing"
)

func wireBytes(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	check(t, err)
	return b
}

func TestPacked(t *testing.T) {
	for _, n := range []int64{math.MinInt64, math.MinInt32, -65, -64, -1, 0, 63, 64, 8192, math.MaxInt32, math.MaxInt64} {
		b := packed(nil, n)
		got, err := readPacked(bytes.NewReader(b), 64)
		if err != nil || got != n {
			t.Fatalf("packed %d (%x): %d, %v", n, b, got, err)
		}
		if n < math.MinInt32 || n > math.MaxInt32 {
			if _, err := readPacked(bytes.NewReader(b), 32); !errors.Is(err, errWire) {
				t.Fatalf("accepted %d as int32", n)
			}
		}
	}
	for _, b := range []string{"80", "8100", "ffffffffffffffffffff01"} {
		if _, err := readPacked(bytes.NewReader(wireBytes(t, b)), 64); err == nil {
			t.Fatalf("accepted malformed packed integer %s", b)
		}
	}
}

func TestFrameBounds(t *testing.T) {
	for _, b := range [][]byte{nil, packed(nil, -1), packed(nil, 0), packed(nil, maxFrame+1), {2, 1}} {
		s := Session{in: bufio.NewReader(bytes.NewReader(b))}
		if _, err := s.readFrame(); err == nil {
			t.Fatalf("accepted length or truncated frame %x", b)
		}
	}
	if _, err := make(message, maxFrame).frame(); !errors.Is(err, errWire) {
		t.Fatal("oversize message accepted")
	}
}

// Response bodies from a direct CE 26.10 proxy. These golden values are
// independent of the request writer and include the channel prefix.
func TestJavaResponses(t *testing.T) {
	const cache = 474565548
	for _, tc := range []struct {
		name, body string
		id         int64
		key        string
		found      bool
		value      any
	}{
		{"missing", "acaecac403000a004205035b0040", 5, "missing", false, nil},
		{"zero", "acaecac403000a004206035b014c07154e047a65726f4c0315410040", 6, "zero", true, int32(0)},
		{"null", "acaecac403000a004207035b014c0b154e086e756c6c61626c654c02156440", 7, "nullable", true, nil},
		{"write", "acaecac403000a004208036440", 8, "", false, nil},
		{"old zero", "acaecac403000a004208034c0315410040", 8, "", true, int32(0)},
		{"old null", "acaecac403000a004208034c02156440", 8, "", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := wireBytes(t, tc.body)
			var key []byte
			if tc.key != "" {
				key = stringKey(t, tc.key)
			}
			parse := func(b []byte) (reply, error) {
				return decode(b, cache, 0, namedCacheMin, tc.id, key)
			}
			got, err := parse(body)
			check(t, err)
			if got.found != tc.found || (got.found && !bytes.Equal(got.value.Bytes(), encoded(t, tc.value).Bytes())) {
				t.Fatalf("unexpected result %+v", got)
			}
			for i := range body {
				if _, err := parse(body[:i]); err == nil {
					t.Fatalf("accepted truncated reply at %d", i)
				}
			}
			if _, err := parse(append(body, 0)); err == nil {
				t.Fatal("accepted trailing data")
			}
		})
	}
}

func TestRejectMismatchedReply(t *testing.T) {
	// Channel 7, NamedCache response, version 10, request 1.
	const header = "07000a00420103"
	const row = "4c04154e016b4c021564"
	key := stringKey(t, "k")
	for name, body := range map[string]string{
		"channel":              "08000a004201035b0040",
		"kind":                 "07010a004201035b0040",
		"version":              "070009004201035b0040",
		"request":              "07000a004202035b0040",
		"write acknowledgment": header + "6440",
		"missing result":       "07000a00420140",
		"foreign key":          header + "5b014c04154e01614c02156440",
		"multiple rows":        header + "5b02" + row + row + "40",
		"bad frame":            header + "5b014c04154e016b4c02006440",
		"bad size":             header + "5b014c04154e016b4c7f156440",
		"missing binary":       header + "5b014c04154e016b6440",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decode(wireBytes(t, body), 7, 0, namedCacheMin, 1, key); !errors.Is(err, errWire) {
				t.Fatalf("unexpected error %v", err)
			}
		})
	}
	if _, err := decode(wireBytes(t, "07000a00420101610364"), 7, 0, namedCacheMin, 1, key); !errors.Is(err, errWire) {
		t.Fatalf("incomplete failure: %v", err)
	}
	if _, err := decode(wireBytes(t, "07000a0042010161036440"), 7, 0, namedCacheMin, 1, key); !errors.Is(err, errRejected) {
		t.Fatalf("failure was not propagated: %v", err)
	}
}

func TestOpenConnection(t *testing.T) {
	b := wireBytes(t, "0000040042010357020e000042bbfa8896da680141b4f096aa090241ebeed3230341acc5b5d3080441b3e1ddac0f0541c5c88a920e0641ed80c7f40c400e000042bcfa8896da680141baf494c50a024197def6e80f0341978ce0f0070441f9a49ae7050541facaf0d90e0641ec80c7f40c4040")
	_, err := decode(b, 0, 0, messaging, 1, nil)
	check(t, err)
	for _, index := range []int{2, 8, 9, len(b) - 1} {
		bad := bytes.Clone(b)
		bad[index]++
		if _, err := decode(bad, 0, 0, messaging, 1, nil); !errors.Is(err, errWire) {
			t.Fatalf("accepted altered handshake at %d", index)
		}
	}
}
