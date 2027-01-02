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
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

const traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func TestTraceValidation(t *testing.T) {
	for _, bad := range []Trace{
		{"", "a=b"}, {strings.ToUpper(traceParent), ""}, {"ff" + traceParent[2:], ""},
		{traceParent[:54], ""}, {traceParent + "\r", ""},
		{"00-" + strings.Repeat("0", 32) + traceParent[35:], ""},
		{traceParent[:36] + "0000000000000000-00", ""},
		{traceParent, "a=b,a=c"}, {traceParent, "key="}, {traceParent, "A=1"}, {traceParent, "k=x=y"},
		{traceParent, "k=a\nb"}, {traceParent, "key=é"}, {traceParent, "0@1=x"},
		{traceParent, "a=" + strings.Repeat("x", 257)}, {traceParent, strings.Repeat(",", 32)},
		{traceParent, strings.Repeat(" ", 513)},
	} {
		if _, err := WithTrace(t.Context(), bad.Parent, bad.State); err == nil {
			t.Errorf("accepted invalid trace %+v", bad)
		}
	}
	for _, state := range []string{"", "tenant=one, 123@vendor=test", "a=b"} {
		ctx, err := WithTrace(t.Context(), traceParent, state)
		check(t, err)
		cleared, err := WithTrace(ctx, "", "")
		check(t, err)
		if TraceFrom(cleared) != (Trace{}) || TraceFrom(ctx) != (Trace{traceParent, state}) {
			t.Fatal("context leaked")
		}
	}
}

// Use the ordinary POF encoder as an independent reference for the map.
// These property numbers match the Java and .NET message factories.
func TestTraceProperties(t *testing.T) {
	fields := map[int64]int64{1: 1, 3: 2, 5: 5, 6: 3, 7: 2, 8: 2, 11: 6, 12: 7, 21: 2, 41: 5, 42: 5, 51: 3, 52: 3, 53: 3, 54: 3, 55: 4, 61: 1}
	for _, state := range []string{"", "go=proof"} {
		ctx, err := WithTrace(t.Context(), traceParent, state)
		check(t, err)
		for kind, index := range fields {
			for _, version := range []int64{10, 11, 12, 13} {
				op := operation{code: kind}
				want := request(7, kind, version, 42)
				var cookie []byte
				if kind == 41 || kind == 55 {
					cookie = []byte{0, 42}
					want.ints(3)
					want.binary(cookie)
				}
				if m := op.request(t.Context(), 7, version, 42, cookie); !bytes.Equal(m, want) {
					t.Fatalf("untraced %d", kind)
				}
				if version >= 12 {
					want = append(want, expectedTrace(t, index, state)...)
				}
				if m := op.request(ctx, 7, version, 42, cookie); !bytes.Equal(m, want) {
					t.Fatalf("traced %d v%d: %x != %x", kind, version, m, want)
				}
			}
		}
		for _, version := range []int64{1, 2} {
			var m, want message
			m.serviceTrace(ctx, version)
			if version == 2 {
				want = expectedTrace(t, 2, state)
			}
			if !bytes.Equal(m, want) {
				t.Fatalf("service v%d", version)
			}
		}
	}
}

func expectedTrace(t *testing.T, field int64, state string) message {
	t.Helper()
	var m message
	entries := pof.Map{{Key: "traceparent", Value: traceParent}}
	if state != "" {
		entries = append(entries, pof.MapEntry{Key: "tracestate", Value: state})
	}
	check(t, m.field(field, entries))
	return m
}

func TestTraceEvents(t *testing.T) {
	decode := func(version byte, tail message) (Event, error) {
		b := append([]byte{version}, wireBytes(t, "004101024c0315412a")...)
		b = append(b, tail...)
		return decodeEvent(&decoder{Reader: bytes.NewReader(append(b, 0x40))}, int64(version))
	}
	valid := expectedTrace(t, 10, "go=proof")
	e, err := decode(12, valid)
	check(t, err)
	if e.Trace != (Trace{traceParent, "go=proof"}) {
		t.Fatalf("missing trace: %+v", e)
	}
	if _, err := decode(11, valid); err == nil {
		t.Error("unexpected trace on legacy event")
	}
	for _, tail := range []message{valid[:len(valid)-1], append(bytes.Clone(valid), valid...), {10, 0x41, 1}} {
		if _, err := decode(12, tail); err == nil {
			t.Error("accepted corrupt event")
		}
	}
	for _, entries := range []pof.Map{
		nil, {{Key: "traceparent", Value: "bad"}}, {{Key: "traceparent", Value: ""}},
		{{Key: "traceparent", Value: traceParent}, {Key: "tracestate", Value: "bad"}},
		{{Key: "traceparent", Value: traceParent}, {Key: "tracestate", Value: strings.Repeat("x", 513)}},
		{{Key: "tracestate", Value: "a=b"}},
	} {
		var m message
		if entries != nil {
			check(t, m.field(10, entries))
		}
		e, err := decode(12, m)
		if err != nil || e.Trace != (Trace{}) || e.ID != 1 {
			t.Fatalf("lost event or contaminated trace: %+v %v", e, err)
		}
	}
	dup := expectedTrace(t, 10, "")
	dup[2] = 2
	dup = append(dup, dup[3:]...)
	if e, err := decode(12, dup); err != nil || e.Trace != (Trace{}) {
		t.Error("ambiguous parent")
	}
}

func TestTraceFactorySelection(t *testing.T) {
	const service, cache = "CacheServiceProtocol", "NamedCacheProtocol"
	for _, tc := range []struct {
		first, second  string
		a, b           int64
		service, cache int32
		bad            bool
	}{
		{service, "", 1, 0, 1, 0, false}, {cache, "", 11, 0, 0, 11, false},
		{service, cache, 1, 10, 1, 10, false}, {cache, service, 11, 1, 1, 11, false},
		{service, service, 1, 1, 0, 0, true}, {cache, cache, 11, 10, 0, 0, true},
		{service, "", 2, 0, 0, 0, true}, {service, "", 0, 0, 0, 0, true},
	} {
		n := int64(1)
		if tc.second != "" {
			n++
		}
		m := versionReply(tc.first, n, pofInt32, tc.a)
		if n == 2 {
			m.ints(pofString, int64(len(tc.second)))
			m = append(m, tc.second...)
			m.ints(pofInt32, tc.b)
		}
		m = append(m, expectedTrace(t, 7, "")...)
		m.ints(-1)
		r, err := decode(m, 0, 0, 3, 1, nil)
		if (err != nil) != tc.bad || r.serviceVersion != tc.service || r.cacheVersion != tc.cache {
			t.Fatalf("%+v: %+v, %v", tc, r, err)
		}
	}
	closeMsg := message{4, 0}
	closeMsg.ints(pofInt32, 7, 1, pofNull)
	closeMsg = append(closeMsg, expectedTrace(t, 2, "")...)
	closeMsg.ints(-1)
	ch, err := closedChannel(&decoder{Reader: bytes.NewReader(closeMsg)})
	if ch != 7 || err != nil {
		t.Fatalf("traced close %d %v", ch, err)
	}
}

func TestTracePartialResponse(t *testing.T) {
	for _, field := range []int64{6, 9} {
		op := operation{code: query, seen: map[string]struct{}{}, traversal: &traversal{cookies: map[string]struct{}{}}}
		m := request(7, partial, 12, 1)
		m.ints(2, entrySetFormat, 5, pofMap, 0, 6)
		m.binary([]byte{1, 2, 3})
		m.ints(7, pofNull, 8, pofNull)
		m = append(m, expectedTrace(t, field, "")...)
		m.ints(-1)
		r, err := op.decode(m, 7, partial, 12, 1)
		if field == 6 && err == nil {
			t.Fatal("accepted trace in wrong field")
		}
		if field == 9 && (err != nil || !bytes.Equal(r.cookie, []byte{1, 2, 3})) {
			t.Fatalf("lost partial result %v: %v", r.cookie, err)
		}
	}
}

// A replacement connection can reuse every channel and request ID while
// independently changing either message factory.
func TestTraceAcrossGenerations(t *testing.T) {
	ctx, err := WithTrace(t.Context(), traceParent, "")
	check(t, err)
	type generation struct{ client, peer *Session }
	var queue []generation
	for _, versions := range [][2]int32{{2, 12}, {1, 11}, {1, 12}, {2, 10}, {2, 13}} {
		s, p := newGeneration(t)
		s.profile.Service, s.profile.NamedCache = versions[0], versions[1]
		queue = append(queue, generation{s, p})
	}
	next := 0
	client, err := newClient(ctx, func(context.Context) (*Session, error) {
		if next >= len(queue) {
			return nil, errors.New("unexpected reconnect")
		}
		next++
		return queue[next-1].client, nil
	})
	check(t, err)
	defer client.Close()
	var h *Handle
	done := make(chan error, 1)
	for i, g := range queue {
		s, p := g.client, g.peer
		go func() {
			if h == nil {
				var e error
				if h, e = client.Ensure(ctx, "test"); e != nil {
					done <- e
					return
				}
			}
			_, e := h.Size(ctx)
			done <- e
		}()
		expect := func(m message) {
			t.Helper()
			m.ints(-1)
			got, e := p.readFrame()
			check(t, e)
			if !bytes.Equal(got, m) {
				t.Fatalf("generation %d: got %x want %x", i, got, m)
			}
		}
		req := request(2, 1, s.serviceVersion(), 1)
		check(t, req.field(1, "test"))
		if s.serviceVersion() == 2 {
			req = append(req, expectedTrace(t, 2, "")...)
		}
		expect(req)
		answer := request(2, 0, s.serviceVersion(), 1)
		check(t, answer.field(3, "channel:7#NamedCacheProtocol"))
		if s.serviceVersion() == 2 {
			answer = append(answer, expectedTrace(t, 6, "go=proof")...)
		}
		respond(t, p, answer)
		expectRequest(t, p, "000d03004202014107")
		ack := message(wireBytes(t, "000e04004202034107"))
		respond(t, p, append(ack, expectedTrace(t, 6, "")...))
		req = request(7, 1, s.cacheVersion(), 3)
		if s.cacheVersion() >= 12 {
			req = append(req, expectedTrace(t, 1, "")...)
		}
		expect(req)
		answer = request(7, 0, s.cacheVersion(), 3)
		answer.ints(3, pofInt32, 1)
		if s.cacheVersion() >= 12 {
			answer = append(answer, expectedTrace(t, 6, "")...)
		}
		respond(t, p, answer)
		check(t, <-done)
		s.Close()
	}
}
