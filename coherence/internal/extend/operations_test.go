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

// A replacement may negotiate an older profile. Refuse expiry before
// claiming a caller, and keep the same channel usable for ordinary puts.
func TestBundleDispatchProfile(t *testing.T) {
	h, _, peer := operationPeer(t)
	k, v := stringKey(t, "k"), encoded(t, int32(1)).Bytes()
	claimed := false
	claim := func() ([]Pair, error) { claimed = true; return []Pair{{k, v}}, nil }
	for _, ttl := range []int64{-1, 1000} {
		if _, err := h.WriteBundle(t.Context(), ttl, nil, claim); !errors.Is(err, ErrBundleExpiryUnsupported) || claimed {
			t.Fatalf("unsupported expiry %v, claimed=%v", err, claimed)
		}
	}
	done := make(chan error, 1)
	go func() { _, e := h.WriteBundle(t.Context(), 0, nil, claim); done <- e }()
	expectRequest(t, peer, "07070a004201")
	respond(t, peer, wireBytes(t, "07000a0042010364"))
	check(t, <-done)
	if !claimed {
		t.Fatal("write did not claim caller")
	}
}

func TestBundleWaitsForBinding(t *testing.T) {
	h, s, peer := operationPeer(t)
	delete(s.caches, h.name)
	h.generation = 0
	live := stringKey(t, "survivor")
	canceled := stringKey(t, "departed")
	value := encoded(t, int32(42)).Bytes()
	caller, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := h.WriteBundle(t.Context(), 0, nil, func() ([]Pair, error) {
			if caller.Err() == nil {
				return []Pair{{canceled, value}, {live, value}}, nil
			}
			return []Pair{{live, value}}, nil
		})
		done <- err
	}()
	expectRequest(t, peer, "020101004201")
	cancel()
	m := message(wireBytes(t, "020001004201"))
	check(t, m.field(3, "channel:7#NamedCacheProtocol"))
	respond(t, peer, m)
	expectRequest(t, peer, "000d03004202014107")
	respond(t, peer, wireBytes(t, "000e04004202034107"))
	frame, err := peer.readFrame()
	check(t, err)
	if bytes.Contains(frame, canceled) || !bytes.Contains(frame, live) {
		t.Fatalf("wrong targets: %x", frame)
	}
	respond(t, peer, wireBytes(t, "07000a0042030364"))
	check(t, <-done)
}

func TestBundleFailedWrite(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reply     string
		uncertain bool
	}{
		{"lost", "", true}, {"wrong ID", "07000a0042020364", true}, {"wrong format", "07000a0042010361", true}, {"rejected", "07000a00420101610364", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, peer := operationPeer(t)
			rows := []Pair{{stringKey(t, "a"), encoded(t, int32(42)).Bytes()}, {stringKey(t, "b"), encoded(t, int32(43)).Bytes()}}
			done := make(chan error, 1)
			go func() {
				_, e := h.WriteBundle(t.Context(), 0, nil, func() ([]Pair, error) { return rows, nil })
				done <- e
			}()
			expectRequest(t, peer, "07070a004201")
			if tc.reply == "" {
				peer.Close()
			} else {
				respond(t, peer, wireBytes(t, tc.reply))
			}
			if err := <-done; err == nil || errors.Is(err, ErrUncertain) != tc.uncertain || (!tc.uncertain && !errors.Is(err, errRejected)) {
				t.Fatal(err)
			}
			if tc.reply != "" {
				expectClosed(t, peer)
			}
		})
	}
}

func keyFragment(id int64, cookie []byte, keys ...[]byte) message {
	m := request(7, partial, namedCacheMin, id)
	m.ints(2, keySetFormat, 4, pofCollection, int64(len(keys)))
	for _, key := range keys {
		m.binary(key)
	}
	if cookie != nil {
		m.ints(6)
		m.binary(cookie)
	}
	m.ints(7, pofNull, 8, pofNull)
	return m
}

func TestKeyOnlyTraversal(t *testing.T) {
	for _, mode := range []string{"foreground", "watch", "duplicate", "entry", "cancel", "release", "replacement"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			h, s, peer := operationPeer(t)
			id := int64(1)
			var w *Watch
			if mode == "watch" {
				w, peer = openTestWatch(t, make(chan Event, 1))
				id = 3
			}
			var received [][]byte
			emit := func(k, v []byte) error {
				if v != nil {
					t.Error("key-only query emitted a value")
				}
				received = append(received, k)
				switch mode {
				case "cancel":
					cancel()
				case "release":
					h.released.Store(true)
				case "replacement":
					s.Close()
				}
				return nil
			}
			done := make(chan error, 1)
			go func() {
				if w != nil {
					done <- w.Scan(ctx, object(61), nil, true, emit)
				} else {
					done <- h.Query(ctx, object(61), true, emit)
				}
			}()
			expect := func(cookie []byte) {
				t.Helper()
				frame, err := peer.readFrame()
				check(t, err)
				want := request(7, query, namedCacheMin, id)
				want.ints(1, 61, 0, -1, 2, pofTrue)
				if cookie != nil {
					want.ints(3)
					want.binary(cookie)
				}
				if !bytes.Equal(frame, packed(want, -1)) {
					t.Fatalf("key request %x", frame)
				}
			}
			expect(nil)
			a, b := stringKey(t, "a"), stringKey(t, "b")
			ka, err := decorate(a, b)
			check(t, err)
			switch mode {
			case "entry":
				respond(t, peer, fragment(t, query, id, "a", nil))
			case "cancel", "release", "replacement":
				respond(t, peer, keyFragment(id, nil, ka, b))
			default:
				cookie := []byte{0x0, 0xff, 0x80}
				respond(t, peer, keyFragment(id, cookie, ka))
				id++
				expect(cookie)
				last := b
				if mode == "duplicate" {
					last = a
				}
				respond(t, peer, keyFragment(id, nil, last))
			}
			err = <-done
			if mode == "watch" || mode == "foreground" {
				check(t, err)
				if len(received) != 2 || !bytes.Equal(received[0], a) || !bytes.Equal(received[1], b) {
					t.Fatalf("keys %x", received)
				}
			} else if err == nil || (mode == "entry" && len(received) != 0) || (mode != "entry" && len(received) != 1) {
				t.Fatalf("keys %x, err %v", received, err)
			}
		})
	}
}

func TestKeyOnlyResponseShape(t *testing.T) {
	bad := func(fields ...int64) message {
		m := request(7, partial, namedCacheMin, 1)
		m.ints(fields...)
		m.ints(7, pofNull, 8, pofNull)
		return m
	}
	for _, frame := range []message{
		bad(2, keySetFormat, 5, pofCollection, 0),
		bad(2, keySetFormat, 4, pofMap, 0),
		bad(2, keySetFormat, 4, pofCollection, -1),
		bad(2, keySetFormat, 4, pofCollection, maxRows+1),
		bad(2, keySetFormat, 4, pofCollection, 1, pofNull),
		keyFragment(1, nil, []byte{external, pofNullByte}),
		keyFragment(1, nil, []byte{external}),
	} {
		op, err := (&Handle{}).selection(query, nil, object(61), nil)
		check(t, err)
		op.keysOnly = true
		if _, err := op.decode(packed(frame, -1), 7, partial, namedCacheMin, 1); err == nil {
			t.Fatalf("accepted %x", frame)
		}
	}
}

// The server can return requested but absent keys in a keys-only
// InKeySet result. Every fragment must use entries, including repairs.
func TestRestrictedKeyTransfer(t *testing.T) {
	h := &Handle{}
	op, err := h.scan(object(72), nil, true)
	check(t, err)
	for i, key := range []string{"first", "second"} {
		id := int64(i + 1)
		want := request(7, query, namedCacheMin, id)
		want.ints(1, 72, 0, -1)
		var cookie []byte
		if i > 0 {
			cookie = []byte{1, 2}
			want.ints(3)
			want.binary(cookie)
		}
		if got := op.request(t.Context(), 7, namedCacheMin, id, cookie); !bytes.Equal(got, want) {
			t.Fatalf("request %x, want %x", got, want)
		}
		frame := packed(fragment(t, query, id, key, nil), -1)
		before := op.traversal.bytes
		reply, err := op.decode(frame, 7, partial, namedCacheMin, id)
		check(t, err)
		if op.traversal.bytes-before != len(frame) || len(reply.rows) != 1 || reply.rows[0].Value != nil || !bytes.Equal(reply.rows[0].Key, stringKey(t, key)) {
			t.Fatal("did not charge complete entry and retain only its key")
		}
	}
	if _, err := op.decode(packed(keyFragment(3, nil, stringKey(t, "third")), -1), 7, partial, namedCacheMin, 3); err == nil {
		t.Fatal("accepted keys without proof of membership")
	}
}
