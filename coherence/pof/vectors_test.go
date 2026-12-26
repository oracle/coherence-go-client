/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strconv"
	"testing"

	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
)

func decodeJSON[T any](t *testing.T, data []byte) T {
	t.Helper()
	var result T
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func longValue(t *testing.T, s string) int64 {
	t.Helper()
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// The JSON lists in S1 contain Integer, Boolean, String, null and maps.
// Sort map keys before explicitly constructing the reversed-order example.
func collectionValue(t *testing.T, value any) any {
	switch x := value.(type) {
	case json.Number:
		n, err := strconv.ParseInt(string(x), 10, 32)
		if err != nil {
			t.Fatal(err)
		}
		return int32(n)
	case []any:
		for i, v := range x {
			x[i] = collectionValue(t, v)
		}
		return x
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		result := make(orderedMap, 0, len(keys))
		for _, k := range keys {
			result = append(result, entry{k, collectionValue(t, x[k])})
		}
		return result
	default:
		return x
	}
}

func fixtureObject(id, version int32, values ...any) object {
	obj := object{typeID: id, version: version}
	for i, v := range values {
		obj.fields = append(obj.fields, property{int32(i), v})
	}
	return obj
}

// Construct inputs from the logical JSON values alone. These property
// layouts are deliberately test-only. They do not register user types or
// implement a public filter, processor or aggregator API.
func fixtureValue(t *testing.T, v pofvectors.Vector) any {
	t.Helper()
	identity := fixtureObject(52, 0)
	switch v.Type {
	case "null":
		return nil
	case "Boolean":
		return decodeJSON[bool](t, v.Value)
	case "Integer":
		return decodeJSON[int32](t, v.Value)
	case "Long":
		return longValue(t, decodeJSON[string](t, v.Value))
	case "Short":
		return decodeJSON[int16](t, v.Value)
	case "Float":
		return decodeJSON[float32](t, v.Value)
	case "Double":
		return decodeJSON[float64](t, v.Value)
	case "String":
		return decodeJSON[string](t, v.Value)
	case "byte[]":
		return decodeJSON[[]byte](t, v.Value)
	case "int[]":
		return decodeJSON[[]int32](t, v.Value)
	case "Binary":
		return decodeJSON[binaryValue](t, v.Value)
	case "Map", "List":
		d := json.NewDecoder(bytes.NewReader(v.Value))
		d.UseNumber()
		var data any
		if err := d.Decode(&data); err != nil {
			t.Fatal(err)
		}
		value := collectionValue(t, data)
		if v.ID == "map-int-string-reversed" {
			slices.Reverse(value.(orderedMap))
		}
		return value
	case "CompositeKey":
		k := decodeJSON[struct{ Tenant, ID string }](t, v.Value)
		return fixtureObject(v.TypeID, v.Version, k.Tenant, longValue(t, k.ID))
	case "Account":
		a := decodeJSON[struct{ Owner, Balance, Currency string }](t, v.Value)
		fields := []any{a.Owner, longValue(t, a.Balance)}
		if v.Version >= 2 {
			fields = append(fields, a.Currency)
		}
		return fixtureObject(v.TypeID, v.Version, fields...)
	case "AlwaysFilter", "IdentityExtractor", "Count":
		return fixtureObject(v.TypeID, v.Version)
	case "MapEventFilter":
		filter := decodeJSON[struct {
			Mask      int32
			Predicate string
		}](t, v.Value)
		var predicate object
		switch filter.Predicate {
		case "always":
			predicate = fixtureObject(61, 0)
		case "gt10":
			predicate = fixtureObject(70, 0, identity, int32(10))
		default:
			t.Fatalf("unknown predicate %s", filter.Predicate)
		}
		return fixtureObject(v.TypeID, v.Version, filter.Mask, predicate)
	case "GreaterFilter":
		x := decodeJSON[struct{ Int32 int32 }](t, v.Value)
		return fixtureObject(v.TypeID, v.Version, identity, x.Int32)
	case "EqualsFilter":
		x := decodeJSON[struct{ Value int32 }](t, v.Value)
		return fixtureObject(v.TypeID, v.Version, identity, x.Value)
	case "UniversalExtractor":
		x := decodeJSON[struct{ Name string }](t, v.Value)
		return fixtureObject(v.TypeID, v.Version, x.Name)
	case "ExtractorProcessor":
		return fixtureObject(v.TypeID, v.Version, identity)
	case "SafeComparator":
		return fixtureObject(v.TypeID, v.Version, nil, compactBool(true))
	case "BigDecimalMax":
		return fixtureObject(v.TypeID, v.Version, false, identity)
	default:
		t.Fatalf("unhandled Java vector type %s", v.Type)
	}
	return nil
}

func fromHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestJavaVectors(t *testing.T) {
	pack, err := pofvectors.Load()
	if err != nil {
		t.Fatal(err)
	}
	generated := make(map[string]string, len(pack.Vectors))
	for _, v := range pack.Vectors {
		t.Run(v.ID, func(t *testing.T) {
			input := fixtureValue(t, v)
			raw, err := marshalRaw(input)
			if err != nil {
				t.Fatal(err)
			}
			framed, err := marshalFramed(input)
			if err != nil {
				t.Fatal(err)
			}
			generated[v.ID] = hex.EncodeToString(framed)
			if !bytes.Equal(framed, append([]byte{fmtExt}, raw...)) {
				t.Fatal("incorrect external envelope")
			}
			if v.Canonical && (hex.EncodeToString(raw) != v.RawHex || generated[v.ID] != v.FramedHex) {
				t.Fatalf("encoded raw %x, framed %x, want %s and %s", raw, framed, v.RawHex, v.FramedHex)
			}

			// Compact and typed booleans both decode to Go bool.
			want := input
			if v.Type == "SafeComparator" {
				want = fixtureObject(v.TypeID, v.Version, nil, true)
			}
			got, err := unmarshalRaw(fromHex(t, v.RawHex))
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("Java raw root: got %#v, %v, want %#v", got, err, want)
			}
			for _, b := range [][]byte{fromHex(t, v.FramedHex), framed} {
				got, err = unmarshalFramed(b)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("framed %x: got %#v, %v, want %#v", b, got, err, want)
				}
			}
		})
	}
	if len(generated) != 49 || len(pack.Invalid) != 5 {
		t.Fatal("unexpected fixture corpus")
	}
	for _, bad := range pack.Invalid {
		t.Run(bad.ID, func(t *testing.T) {
			expected := map[string]error{"truncated": errTruncated, "framing": errFraming}[bad.Error]
			if _, err := unmarshalFramed(fromHex(t, bad.FramedHex)); expected == nil || !errors.Is(err, expected) {
				t.Fatalf("got %v, want %s", err, bad.Error)
			}
		})
	}
	// A missing entry has no payload. A present null and empty string both do.
	for _, p := range pack.Presence {
		if (generated[p.Vector] != "") != p.Present || (!p.Present && p.FramedHex != "") {
			t.Fatalf("invalid presence example %+v", p)
		}
	}
	if path := os.Getenv("COHERENCE_POF_VECTOR_OUTPUT"); path != "" && !t.Failed() {
		data, err := json.MarshalIndent(generated, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, append(data, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}
