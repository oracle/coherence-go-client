/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

func operationPeer(t *testing.T) (*Handle, *Session, *Session) {
	t.Helper()
	s, peer := newGeneration(t)
	c, err := newClient(t.Context(), func(context.Context) (*Session, error) { return s, nil })
	check(t, err)
	t.Cleanup(c.Close)
	s.caches["orders"] = &Cache{name: "orders", session: s, id: 7}
	return &Handle{client: c, name: "orders", generation: 1}, s, peer
}

func TestRoutingIdentity(t *testing.T) {
	h := &Handle{}
	key := stringKey(t, "tenant")
	a, err := h.key(key)
	check(t, err)
	h.AssociatedKey = func([]byte) ([]byte, error) { return key, nil }
	other := stringKey(t, "tenant:second")
	b, err := h.key(other)
	check(t, err)
	if a[0] != 13 || !bytes.Equal(a[:len(a)-len(key)], b[:len(b)-len(other)]) || !bytes.Equal(undecorate(b), other) {
		t.Fatal("associated key substituted for identity")
	}
	for _, bad := range [][]byte{{13}, {13, 0x80}, {13, 0x80, 0}} {
		if undecorate(bad) != nil {
			t.Fatal("malformed partition accepted")
		}
	}
	if !bytes.Equal(undecorate(append(b[:len(b)-len(other):len(b)-len(other)], a...)), a) {
		t.Fatal("nested decoration removed")
	}
	op, err := h.selection(getAll, [][]byte{key, other}, nil, nil)
	check(t, err)
	m := request(7, 0, namedCacheMin, 1)
	m.ints(3, pofMap, 2)
	m.binary(a)
	m.binary(encoded(t, nil).Bytes())
	m.binary(other)
	m.binary(encoded(t, int64(0)).Bytes())
	m.ints(-1)
	got, err := op.decode(m, 7, 0, namedCacheMin, 1)
	check(t, err)
	if len(got.rows) != 2 || !bytes.Equal(got.rows[0].Key, key) || !bytes.Equal(got.rows[1].Key, other) {
		t.Fatal("key identity")
	}
}

func TestBulkResponseIntegrity(t *testing.T) {
	h := &Handle{}
	k := stringKey(t, "k")
	wire, err := h.key(k)
	check(t, err)
	for name, keys := range map[string][][]byte{"duplicate": {k, k}, "decorated duplicate": {k, wire}, "unrequested": {k, stringKey(t, "a")}, "bad decoration": {{13}}, "nested decoration": {append([]byte{13, 0}, wire...)}} {
		t.Run(name, func(t *testing.T) {
			for _, code := range []int64{getAll, invokeKeys} {
				op, e := h.selection(code, [][]byte{k}, nil, object(16))
				check(t, e)
				m := request(7, 0, namedCacheMin, 1)
				m.ints(3, pofMap, int64(len(keys)))
				for _, key := range keys {
					m.binary(key)
					m.binary(encoded(t, nil).Bytes())
				}
				m.ints(-1)
				if rows, e := op.decode(m, 7, 0, namedCacheMin, 1); !errors.Is(e, errWire) || len(rows.rows) != 0 {
					t.Fatalf("accepted op %d: %v", code, e)
				}
			}
		})
	}
}

func fragment(t *testing.T, code, id int64, key string, cookie []byte) message {
	t.Helper()
	m := request(7, partial, namedCacheMin, id)
	if code == query {
		m.ints(2, entrySetFormat, 5)
	} else {
		m.ints(3)
	}
	m.ints(pofMap, 1)
	m.binary(stringKey(t, key))
	m.binary(encoded(t, int32(41)).Bytes())
	if cookie != nil {
		m.ints(6)
		m.binary(cookie)
	}
	m.ints(7, pofNull, 8, pofNull)
	return m
}

func TestPartialTraversal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    int64
		failure bool
	}{
		{"success", query, false}, {"failure", query, true}, {"duplicate", query, true}, {"cycle", query, true}, {"loss", invokeFilter, true}, {"processor", invokeFilter, false}, {"replacement", query, true}, {"release", query, true}, {"cancel", query, true}, {"cancel-processor", invokeFilter, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, s, peer := operationPeer(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var received []string
			done := make(chan error, 1)
			cookie := []byte{0, 13, 0xff, 42}
			op, err := h.selection(tc.code, nil, object(61), object(16))
			check(t, err)
			go func() {
				done <- h.stream(ctx, op, func(k, v []byte) error {
					received = append(received, string(k))
					switch tc.name {
					case "release":
						h.released.Store(true)
					case "replacement":
						s.Close()
					case "cancel", "cancel-processor":
						cancel()
					}
					return nil
				})
			}()
			first, e := peer.readFrame()
			check(t, e)
			want := request(7, tc.code, namedCacheMin, 1)
			want = append(want, op.fields...)
			if !bytes.Equal(first, packed(want, -1)) {
				t.Fatal("first request")
			}
			respond(t, peer, fragment(t, tc.code, 1, "a", cookie))
			switch tc.name {
			case "cancel", "cancel-processor", "release", "replacement":
			default:
				second, e := peer.readFrame()
				check(t, e)
				want = request(7, tc.code, namedCacheMin, 2)
				want = append(want, op.fields...)
				want.ints(3)
				want.binary(cookie)
				want.ints(-1)
				if !bytes.Equal(want, second) {
					t.Fatalf("wrong continuation %x", second)
				}
				switch tc.name {
				case "failure":
					m := request(7, partial, namedCacheMin, 2)
					m.ints(1, pofTrue, 3, pofNull)
					respond(t, peer, m)
				case "duplicate":
					respond(t, peer, fragment(t, tc.code, 2, "a", nil))
				case "cycle":
					respond(t, peer, fragment(t, tc.code, 2, "b", cookie))
				case "loss":
					peer.Close()
				default:
					respond(t, peer, fragment(t, tc.code, 2, "b", nil))
				}
			}
			err = <-done
			if tc.name == "cancel-processor" && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if (err != nil) != tc.failure || len(received) == 0 || received[0] != string(stringKey(t, "a")) {
				t.Fatalf("received %d, %v", len(received), err)
			}
			if tc.failure && len(received) != 1 || !tc.failure && (len(received) != 2 || received[1] != string(stringKey(t, "b"))) {
				t.Fatalf("invalid partial result %v", received)
			}
			if errors.Is(err, ErrUncertain) != (tc.name == "loss" || tc.name == "cancel-processor") {
				t.Fatalf("wrong certainty: %v", err)
			}
			if tc.name == "replacement" && h.client.generation != 1 {
				t.Fatal("reconnected mid-query")
			}
		})
	}
}

func TestPartialEnvelope(t *testing.T) {
	frame := packed(fragment(t, query, 1, "a", nil), -1)
	op := func() operation {
		o, err := (&Handle{}).selection(query, nil, object(61), nil)
		check(t, err)
		return o
	}
	for i := range frame {
		if _, e := op().decode(frame[:i], 7, partial, namedCacheMin, 1); e == nil {
			t.Fatalf("accepted prefix %d", i)
		}
	}
	for _, bad := range [][]byte{append(bytes.Clone(frame), 0), packed(fragment(t, query, 1, "a", make([]byte, maxCookie+1)), -1), append(bytes.Clone(frame[:len(frame)-5]), 7, 0x64, 8, 0x61, 0x40)} {
		if _, e := op().decode(bad, 7, partial, namedCacheMin, 1); e == nil {
			t.Fatal("accepted malformed partial")
		}
	}
	for _, test := range []string{"pages", "bytes"} {
		o := op()
		if test == "bytes" {
			o.traversal.bytes = maxResultBytes
		} else {
			for i := range maxPages - 1 {
				o.traversal.cookies[string(rune(i))] = struct{}{}
			}
		}
		if _, e := o.decode(packed(fragment(t, query, 1, "a", []byte("cookie")), -1), 7, partial, namedCacheMin, 1); !errors.Is(e, errWire) {
			t.Fatal(test)
		}
	}
}
