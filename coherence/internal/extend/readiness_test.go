/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"context"
	"errors"
	"testing"
)

func versionReply(name string, count, typ, version int64) message {
	m := request(0, 0, 4, 1)
	m.ints(3, pofArray, 2, 14, 0, 0, pofInt64, 1, -1, 14, 0, 0, pofInt64, 2, -1)
	m.ints(6, pofMap, count, pofString, int64(len(name)))
	m = append(m, name...)
	m.ints(typ, version)
	return m
}

func TestVersionSelection(t *testing.T) {
	const protocol = "NamedCacheProtocol"
	downgrade := versionReply(protocol, 1, pofInt32, 10)
	downgrade.ints(-1)
	r, err := decode(downgrade, 0, 0, 3, 1, nil)
	check(t, err)
	if r.cacheVersion != 10 {
		t.Fatalf("wrong version: %v", r.cacheVersion)
	}
	if _, err := decodeResponse(downgrade, 0, 0, 3, 1, nil, true, false); err == nil {
		t.Fatal("NameService accepted a cache negotiation")
	}
	for _, bad := range []message{
		versionReply(protocol, 1, pofInt32, 9),
		versionReply(protocol, 1, pofInt32, 12),
		versionReply(protocol, 1, pofInt64, 10),
		versionReply("CacheServiceProtocol", 1, pofInt32, 10),
		versionReply("unknown", 1, pofInt32, 10),
		versionReply(protocol, 0, pofInt32, 10),
		versionReply(protocol, 2, pofInt32, 10),
		downgrade, // extra terminator
	} {
		bad.ints(-1)
		if _, err := decode(bad, 0, 0, 3, 1, nil); !errors.Is(err, errWire) {
			t.Fatalf("accepted invalid selection %x: %v", bad, err)
		}
	}
}

func TestReadyReply(t *testing.T) {
	op := operation{code: ready}
	for _, tail := range [][]int64{
		{-1}, {3, pofNull, -1}, {3, pofInt32, 1, -1}, {3, pofBoolean, 2, -1},
		{3, pofBoolean, 0}, {3, pofBoolean, 1, -1, -1},
	} {
		m := request(7, 0, 11, 3)
		m.ints(tail...)
		if _, err := op.decode(m, 7, 0, 11, 3); err == nil {
			t.Fatalf("accepted malformed Ready response %x", m)
		}
	}
	m := request(7, 0, 10, 3)
	m.ints(3, pofBoolean, 1, -1)
	if _, err := op.decode(m, 7, 0, 11, 3); err == nil {
		t.Fatal("accepted reply from wrong message factory")
	}
}

// Reuse every numeric ID on the next connection. A retained handle must
// recheck the current factory, even when IsReady itself initiates recovery.
func TestReadyAcrossGenerations(t *testing.T) {
	a, p := newGeneration(t)
	b, q := newGeneration(t)
	c, r := newGeneration(t)
	a.profile.NamedCache, c.profile.NamedCache = 11, 11
	sessions := []*Session{a, b, c}
	client, err := newClient(t.Context(), func(context.Context) (*Session, error) {
		if len(sessions) == 0 {
			return nil, errors.New("unexpected dial")
		}
		s := sessions[0]
		sessions = sessions[1:]
		return s, nil
	})
	check(t, err)
	defer client.Close()
	var h *Handle
	done := make(chan error, 1)
	go func() { var e error; h, e = client.Ensure(t.Context(), "test"); done <- e }()
	ensureReply(t, p)
	check(t, <-done)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = h.IsReady(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled readiness: %v", err)
	}
	type result struct {
		ready bool
		err   error
	}
	results := make(chan result, 1)
	read := func() { v, e := h.IsReady(t.Context()); results <- result{v, e} }
	go read()
	expectRequest(t, p, "073d0b00420340")
	p.Close()
	if got := <-results; got.err == nil || got.ready || errors.Is(got.err, ErrReadyUnsupported) || client.Profile() != (Profile{}) {
		t.Fatalf("lost reply: %+v, %+v", got, client.Profile())
	}
	go read()
	if got := <-results; !errors.Is(got.err, ErrReadyUnsupported) || got.ready || client.Profile().NamedCache != 10 {
		t.Fatalf("v10 refusal: %+v, %+v", got, client.Profile())
	}
	go func() { _, e := h.Size(t.Context()); done <- e }()
	ensureReply(t, q)
	expectRequest(t, q, "07010a00420340")
	respond(t, q, wireBytes(t, "07000a004203034101"))
	check(t, <-done)
	b.Close()
	go read()
	ensureReply(t, r)
	expectRequest(t, r, "073d0b00420340")
	respond(t, r, wireBytes(t, "07000b004203034a00"))
	if got := <-results; got.err != nil || got.ready || client.Profile().NamedCache != 11 || client.Profile().Generation != 3 {
		t.Fatalf("v11 false: %+v, %+v", got, client.Profile())
	}
	h.Deactivate()
	if _, err = h.IsReady(t.Context()); !errors.Is(err, ErrReleased) {
		t.Fatalf("released readiness: %v", err)
	}
}
