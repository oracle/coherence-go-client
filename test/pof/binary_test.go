/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
)

func rawFixture(t *testing.T, id string) pof.RawValue {
	t.Helper()
	data, err := pofvectors.Frame(id)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := pof.NewRawValue(data)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestRawValueRequiresPOF(t *testing.T) {
	addr, _, _ := startProxy(t, "127.0.0.1:0", 1, 0)
	s, err := coherence.NewSession(t.Context(), coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithScope("json"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err = coherence.GetNamedMap[string, pof.RawValue](s, "map"); !errors.Is(err, pof.ErrUnsupported) {
		t.Fatalf("raw JSON map: %v", err)
	}
	if _, err = coherence.GetNamedCache[string, pof.RawValue](s, "cache"); !errors.Is(err, pof.ErrUnsupported) {
		t.Fatalf("raw JSON cache: %v", err)
	}
}

// The scripted proxy accepts only EnsureCache and the initial Events stream.
// Any cache operation reaching it here would be a client-side validation bug.
func TestRejectPOFKeysBeforeSend(t *testing.T) {
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprintf("v%d", protocol), func(t *testing.T) {
			addr, _, _ := startProxy(t, "127.0.0.1:0", protocol, 0)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithScope("pof"))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			m, err := coherence.GetNamedMap[any, pof.RawValue](s, "unsafe")
			if err != nil {
				t.Fatal(err)
			}
			value := rawFixture(t, "account-v2")
			check := func(err error) {
				t.Helper()
				if !errors.Is(err, pof.ErrUnsupported) {
					t.Fatalf("expected local key rejection, got %v", err)
				}
			}
			l := coherence.NewMapListener[any, pof.RawValue]()
			for _, k := range []any{nil, []byte{1}, new(int64), math.NaN(), value, int(1)} {
				_, err = m.Put(ctx, k, value)
				check(err)
				_, err = m.Get(ctx, k)
				check(err)
				_, err = m.ReplaceMapping(ctx, k, value, value)
				check(err)
				_, err = m.RemoveMapping(ctx, k, value)
				check(err)
				check(m.AddKeyListener(ctx, l, k))
				check(m.RemoveKeyListener(ctx, l, k))
			}
			check(m.PutAll(ctx, map[any]pof.RawValue{int32(1): value, int(1): value}))
			for _, keys := range [][]any{{true, []byte{1}}, {int32(1), int32(1)}} {
				ch := m.GetAll(ctx, keys)
				check((<-ch).Err)
				if _, ok := <-ch; ok {
					t.Fatal("expected closed error stream")
				}
			}
		})
	}
}

func TestLiveRawValues(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("set GO_POF_TEST_ADDRESS to the isolated conversion fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	// No Go registry, including for the S2 Account.
	s, err := coherence.NewSession(ctx, coherence.WithPlainText(), coherence.WithAddress(address), coherence.WithFormat("pof"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checkNegotiated(t, s, "pof")
	null := rawFixture(t, "null")
	// Type 10003 is structurally valid but unknown to S2.
	unknown, err := pof.NewRawValue([]byte{0x15, 0x93, 0x9c, 1, 0, 0x40})
	if err != nil {
		t.Fatal(err)
	}
	m, err := coherence.GetNamedCache[string, pof.RawValue](s, "pof-"+uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	if v, err := m.Get(ctx, "a"); err != nil || v != nil {
		t.Fatalf("absent: %v %v", v, err)
	}
	for _, v := range []pof.RawValue{unknown, null} {
		if _, err = m.Put(ctx, "a", v); err != nil {
			t.Fatal(err)
		}
		if present, err := m.ContainsKey(ctx, "a"); err != nil || !present {
			t.Fatalf("stored %x: present %t, %v", v.Bytes(), present, err)
		}
		got, err := m.Get(ctx, "a")
		if err != nil || got == nil || !bytes.Equal(got.Bytes(), v.Bytes()) {
			t.Fatalf("raw value: %v %v", got, err)
		}
	}
	if v, err := m.GetOrDefault(ctx, "a", unknown); err != nil || v == nil || !bytes.Equal(v.Bytes(), null.Bytes()) {
		t.Fatalf("stored null replaced with default: %v %v", v, err)
	}
	target, err := coherence.GetNamedMap[string, pof.RawValue](s, "java-"+uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	if v, err := target.Get(ctx, "a"); err != nil || v != nil {
		t.Fatalf("absent on Java storage: %v %v", v, err)
	}
	// Java storage needs a Java application class to convert this frame.
	if _, err = target.Put(ctx, "a", unknown); err == nil {
		t.Fatal("unknown type converted to Java storage")
	}
	t.Logf("expected conversion error: %v", err)
	if size, err := target.Size(ctx); err != nil || size != 0 {
		t.Fatalf("failed conversion changed cache: %d %v", size, err)
	}
	account := rawFixture(t, "account-v2")
	if _, err = target.Put(ctx, "a", account); err != nil {
		t.Fatal(err)
	}
	if v, err := target.Get(ctx, "a"); err != nil || v == nil || !bytes.Equal(v.Bytes(), account.Bytes()) {
		t.Fatalf("registered conversion: %v %v", v, err)
	}
	if err = m.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
	if err = target.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
}
