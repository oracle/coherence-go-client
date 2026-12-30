/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"
)

func TestJSONKeyNumbers(t *testing.T) {
	s := &Session{sessOpts: &SessionOptions{Format: "json"}}
	keys := sessionKeySerializer[any](s)
	bc := &baseClient[any, int]{session: s, format: "json", keySerializer: keys}
	const high = int64(1<<53 + 1)
	for _, tc := range []struct {
		raw  string
		want any
	}{
		{"true", true}, {"1", float64(1)}, {"0", float64(0)}, {"1.25", 1.25}, {"9007199254740992", float64(high - 1)},
		{"9007199254740993", high}, {"-9007199254740993", -high},
		{"9223372036854775807", int64(math.MaxInt64)}, {"-9223372036854775808", int64(math.MinInt64)},
		{"18446744073709551615", uint64(math.MaxUint64)},
		{"1000000000000000100", int64(1000000000000000100)},
	} {
		raw := "\x15" + tc.raw
		k, frame, err := bc.viewKey(raw)
		if err != nil || k != tc.want || frame != raw || !bc.stableNearKey(k) {
			t.Errorf("key %q => %T %v, frame %q: %v", tc.raw, k, k, frame, err)
		}
	}
	if k, raw, err := bc.viewKey(`"\u0061"`); err == nil || k != nil || raw != "" {
		t.Error("missing prefix accepted")
	}
	if k, raw, err := bc.viewKey("\x15" + `"\u0061"`); err != nil || k != "a" || raw != "\x15\"a\"" {
		t.Errorf("escaped key %v %q %v", k, raw, err)
	}
	v, err := sessionSerializer[any](s).Deserialize([]byte("\x159007199254740993"))
	if err != nil || *v != float64(high) {
		t.Fatal("changed JSON value decoding")
	}
	plan, err := bc.reconciliationKeys(t.Context(), []any{float64(high - 1), high})
	if err != nil || len(plan.want) != 2 || plan.restrict {
		t.Fatalf("repair plan %+v: %v", plan, err)
	}
	got := map[any]string{}
	err = bc.readRepairs(t.Context(), &viewPredicate{}, plan, func(_ context.Context, _ []byte, emit func([]byte, []byte) error) error {
		if err := emit([]byte("\x159007199254740993"), []byte("\x1542")); err != nil {
			return err
		}
		return emit([]byte("\x159007199254740992"), []byte("\x157"))
	}, func(k string, v []byte) error { got[plan.want[k]] = string(v); return nil })
	if err != nil || got[high] != "\x1542" || got[float64(high-1)] != "\x157" {
		t.Fatalf("repair %v: %v", got, err)
	}
}

func TestJSONUnrepresentableKey(t *testing.T) {
	s := &Session{sessOpts: &SessionOptions{Format: "json"}}
	keys := sessionKeySerializer[any](s)
	for _, raw := range []string{"-0", "18446744073709551616", "1.00000000000000001", "9007199254740993.0", "01", "1e999", `{"@class":"math.BigInt","value":"1"}`} {
		if k, err := keys.Deserialize([]byte("\x15" + raw)); err == nil {
			t.Errorf("accepted %s as %v", raw, k)
		}
	}
	if _, err := sessionKeySerializer[float64](s).Deserialize([]byte("\x159007199254740993")); err == nil {
		t.Fatal("lossy float64 key")
	}
	if _, err := sessionKeySerializer[float32](s).Deserialize([]byte("\x1516777217")); err == nil {
		t.Fatal("lossy float32 key")
	}
	if _, err := keys.Serialize(math.Copysign(0, -1)); err == nil {
		t.Fatal("negative zero aliases zero")
	}
}

func TestJSONDynamicKeyListener(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[any, string](s, "numeric")
			if err != nil {
				t.Fatal(err)
			}
			events := make(chan any, 1)
			listener := NewMapListener[any, string]().OnInserted(func(e MapEvent[any, string]) {
				k, err := e.Key()
				if err != nil || k == nil {
					events <- nil
					return
				}
				events <- *k
			})
			ctx := t.Context()
			add := runListenerOp(func() error { return m.AddKeyListener(ctx, listener, int64(0)) })
			receiveListener(t, calls).send(t, "before-ack", "ack")
			requireListenerSuccess(t, add)
			if got := receiveListener(t, events); got != float64(0) {
				t.Fatalf("received %T %v", got, got)
			}
			remove := runListenerOp(func() error { return m.RemoveKeyListener(ctx, listener, 0) })
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, remove)
			for _, key := range []any{nil, []int{1}, math.Copysign(0, -1), "\xff", json.Number("1.00000000000000001")} {
				if err := m.AddKeyListener(ctx, listener, key); err == nil {
					t.Errorf("registered invalid key %T", key)
				}
			}
		})
	}
}

func TestJSONTypedKeyIdentity(t *testing.T) {
	s := &Session{sessOpts: &SessionOptions{Format: "json"}}
	type idKey struct {
		ID int64 `json:"id"`
	}
	type otherKey struct {
		ID     int64  `json:"id"`
		Tenant string `json:"tenant,omitempty"`
	}
	frame := func(s string) []byte { return []byte("\x15" + s) }
	strings := sessionKeySerializer[string](s)
	for _, name := range []string{"BigInt", "BigDec"} {
		raw := frame(`{"@class":"math.` + name + `","value":"1"}`)
		if key, err := strings.Deserialize(raw); !errors.Is(err, ErrInvalidJSONKey) || key != nil {
			t.Errorf("decoded %s as string key %v", name, key)
		}
		if value, err := sessionSerializer[string](s).Deserialize(raw); err != nil || value == nil || *value != "1" {
			t.Fatalf("value decoding changed: %v, %v", value, err)
		}
	}
	keys := sessionKeySerializer[idKey](s)
	for _, raw := range []string{`{"id":1,"tenant":"east"}`, `{"id":1,"extra":null}`, `{"ID":1}`, `{"id":2,"id":1}`, `{}`} {
		if key, err := keys.Deserialize(frame(raw)); err == nil || key != nil {
			t.Errorf("lossy key %s accepted as %v", raw, key)
		}
	}
	rich := frame(`{"id":9007199254740993,"tenant":"\u0065ast"}`)
	if key, err := sessionKeySerializer[otherKey](s).Deserialize(rich); err != nil || key == nil || *key != (otherKey{1<<53 + 1, "east"}) {
		t.Fatalf("compatible key %v: %v", key, err)
	}
	if key, err := sessionKeySerializer[otherKey](s).Deserialize(frame(`{"tenant":"east","id":1}`)); !errors.Is(err, ErrInvalidJSONKey) || key != nil {
		t.Fatal("reordered key fields accepted")
	}
	if value, err := sessionSerializer[idKey](s).Deserialize(rich); err != nil || value == nil || value.ID != 1<<53+1 {
		t.Fatalf("ordinary value %v: %v", value, err)
	}
	if key, err := strings.Deserialize(frame(`"a\u003cb"`)); err != nil || key == nil || *key != "a<b" {
		t.Fatalf("escaped string: %v, %v", key, err)
	}
	if key, err := sessionKeySerializer[[1]int](s).Deserialize(frame("[1,2]")); err == nil || key != nil {
		t.Fatal("extra array element discarded")
	}
	if key, err := sessionKeySerializer[[1]int](s).Deserialize(frame("[1]")); err != nil || key == nil || *key != [1]int{1} {
		t.Fatalf("compatible array %v: %v", key, err)
	}
}

func TestJSONKeyUTF16(t *testing.T) {
	keys := sessionKeySerializer[string](&Session{sessOpts: &SessionOptions{Format: "json"}})
	for raw, want := range map[string]string{
		`"\ud83d\ude00"`: "😀", `"\\ud800"`: `\ud800`, `"\ufffd"`: "�",
	} {
		if key, err := keys.Deserialize([]byte("\x15" + raw)); err != nil || key == nil || *key != want {
			t.Errorf("valid string key %s: %v, %v", raw, key, err)
		}
	}
	for _, raw := range []string{`"\ud800"`, `"\udc00"`, `"\ud800\u0031"`, `"\ud800\ud800"`, "\"\xff\""} {
		if key, err := keys.Deserialize([]byte("\x15" + raw)); !errors.Is(err, ErrInvalidJSONKey) || key != nil {
			t.Errorf("lossy string key %q: %v, %v", raw, key, err)
		}
	}
}
