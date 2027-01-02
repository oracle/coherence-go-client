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
	"fmt"
	"net"
	"slices"
	"testing"
	"time"
)

func TestNamedCacheEventFields(t *testing.T) {
	for _, tc := range []struct {
		name, fields string
		want         Event
	}{
		{"update with unmatched slot", "004102015842020100024c06154e036b6579034c0315412a044c0315412940", Event{ID: 2, Filters: []int64{1}, Key: wireBytes(t, "154e036b6579"), Old: wireBytes(t, "154129"), New: wireBytes(t, "15412a")}},
		{"prime", "004102024c06154e036b6579034c0315412904640561086140", Event{ID: 2, Key: wireBytes(t, "154e036b6579"), New: wireBytes(t, "154129"), Priming: true, Synthetic: true}},
		{"expiry", "004103024c0315412a0561096140", Event{ID: 3, Key: wireBytes(t, "15412a"), Expired: true, Synthetic: true}},
		{"transformed", "004101015842020003024c0315412a06410240", Event{ID: 1, Key: wireBytes(t, "15412a"), Transformed: true, Filters: []int64{3}}},
		{"truncate", "004100026403640464076140", Event{Truncated: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := wireBytes(t, "0a"+tc.fields)
			e, err := decodeEvent(&decoder{Reader: bytes.NewReader(data)}, namedCacheMin)
			check(t, err)
			w := tc.want
			if e.ID != w.ID || !slices.Equal(e.Filters, w.Filters) || !bytes.Equal(e.Key, w.Key) || !bytes.Equal(e.New, w.New) || !bytes.Equal(e.Old, w.Old) || e.Synthetic != w.Synthetic || e.Priming != w.Priming || e.Expired != w.Expired || e.Transformed != w.Transformed || e.Truncated != w.Truncated {
				t.Fatalf("got %+v", e)
			}
			for i := range data {
				if _, err := decodeEvent(&decoder{Reader: bytes.NewReader(data[:i])}, namedCacheMin); err == nil {
					t.Fatalf("accepted partial frame at %d", i)
				}
			}
		})
	}
	for _, fields := range []string{"0a40", "09004102024c0315412a40", "0a004104024c0315412a40", "0a004102024c0315412a076140", "0a004101024c0315412a06410340", "0a004101024c0315412a0561056140", "0a0041010158420140024c0315412a40", "0a004101024c0315412a4040"} {
		if _, err := decodeEvent(&decoder{Reader: bytes.NewReader(wireBytes(t, fields))}, namedCacheMin); err == nil {
			t.Fatalf("accepted %s", fields)
		}
	}
}

func openTestWatch(t *testing.T, events chan Event) (*Watch, *Session) {
	t.Helper()
	s, p := newGeneration(t)
	h := &Handle{client: &Client{life: t.Context(), connect: func(context.Context) (*Session, error) { return s, nil }}, name: "test"}
	ready := make(chan *Watch, 1)
	go func() {
		w, err := h.Watch(t.Context(), func(e Event) { events <- e }, nil)
		if err != nil {
			t.Errorf("open watch: %v", err)
		}
		ready <- w
	}()
	ensureReply(t, p)
	w := <-ready
	if w == nil {
		t.Fatal("missing watch")
	}
	t.Cleanup(func() { w.Close(); _ = w.Wait() })
	return w, p
}

func TestWatchAcknowledgement(t *testing.T) {
	for _, mode := range []string{"ok", "cancel", "disconnect", "wrong-id", "wrong-channel", "wrong-ack", "wrong-event-channel", "destroy"} {
		t.Run(mode, func(t *testing.T) {
			events := make(chan Event, 3)
			w, p := openTestWatch(t, events)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			done := make(chan error, 1)
			key := stringKey(t, "key")
			go func() { done <- w.Change(ctx, key, nil, 0, true, false, false) }()
			expectRequest(t, p, "070b0a004203014c")
			respond(t, p, wireBytes(t, "070d0a004101024c06154e036b6579034c031541290464"))
			select {
			case e := <-events:
				if e.ID != 1 || !bytes.Equal(e.Key, key) {
					t.Fatalf("early event %+v", e)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-done:
				t.Fatalf("completed before ACK: %v", err)
			default:
			}
			switch mode {
			case "ok":
				respond(t, p, wireBytes(t, "07000a0042030364"))
				check(t, <-done)
				go func() { done <- w.Change(ctx, key, nil, 0, false, false, false) }()
				expectRequest(t, p, "070b0a004204014c")
				respond(t, p, wireBytes(t, "07000a0042040364"))
				check(t, <-done)
				return
			case "cancel":
				cancel()
			case "disconnect":
				p.Close()
			case "wrong-id":
				respond(t, p, wireBytes(t, "07000a0042040364"))
			case "wrong-channel":
				respond(t, p, wireBytes(t, "08000a0042030364"))
			case "wrong-ack":
				respond(t, p, wireBytes(t, "07000a004203034a01"))
			case "wrong-event-channel":
				respond(t, p, wireBytes(t, "080d0a0041000264036404640761"))
			case "destroy":
				respond(t, p, wireBytes(t, "0014040041070164"))
			}
			if err := <-done; err == nil || mode == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatalf("change: %v", err)
			}
			if w.Wait() == nil {
				t.Fatal("gap not reported")
			}
			if mode == "destroy" {
				select {
				case e := <-events:
					if !e.Destroyed {
						t.Fatal("missing destroy")
					}
				default:
					t.Fatal("no event")
				}
			} else if len(events) != 0 {
				t.Fatal("loss or malformed reply synthesized a lifecycle event")
			}
		})
	}
}

func TestWatchReusedChannel(t *testing.T) {
	events := make(chan Event, 2)
	old, first := openTestWatch(t, events)
	done := make(chan error, 1)
	key := stringKey(t, "key")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	go func() { done <- old.Change(ctx, key, nil, 0, true, false, false) }()
	expectRequest(t, first, "070b0a004203")
	old.Close()
	if <-done == nil || old.Wait() == nil {
		t.Fatal("lost registration reported success")
	}
	replacement, second := openTestWatch(t, events)
	go func() { done <- replacement.Change(ctx, key, nil, 0, true, false, false) }()
	expectRequest(t, second, "070b0a004203")
	// Channel and request IDs are identical. An old ACK and late close
	// cannot complete or retire the replacement.
	old.Close()
	ack := message(wireBytes(t, "07000a0042030364"))
	frame, err := ack.frame()
	check(t, err)
	if _, err = first.conn.Write(frame); err == nil {
		t.Fatal("accepted stale ACK")
	}
	select {
	case err = <-done:
		t.Fatalf("replacement completed before ACK: %v", err)
	default:
	}
	respond(t, second, ack)
	check(t, <-done)
	respond(t, second, wireBytes(t, "070d0a0041000264036404640761"))
	select {
	case e := <-events:
		if !e.Truncated {
			t.Fatalf("expected idle truncate: %+v", e)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestForegroundLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name, marker string
		valid        bool
	}{
		{"truncate", "070d0a0041000264036404640761", true},
		{"late close", "0014040041070164", true},
		{"foreign close", "0014040041080164", false},
		{"close with cause", "001404004107014a01", false},
		{"entry on unregistered channel", "070d0a004101024c0315412a", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, peer := pipeCache(t)
			s := cache.session
			s.retire(cache)
			done := make(chan error, 1)
			go func() {
				_, err := s.Ensure(t.Context(), "replacement")
				done <- err
			}()
			expectRequest(t, peer, "020101004201")
			respond(t, peer, wireBytes(t, tc.marker))
			if !tc.valid {
				if err := <-done; err == nil || !s.IsClosed() {
					t.Fatalf("accepted invalid lifecycle: %v", err)
				}
				return
			}
			m := message(wireBytes(t, "020001004201"))
			check(t, m.field(3, "channel:7#NamedCacheProtocol"))
			respond(t, peer, m)
			expectRequest(t, peer, "000d03004202014107")
			respond(t, peer, wireBytes(t, "000e04004202034107"))
			check(t, <-done)
			if len(s.retired) != 0 || s.caches["replacement"].destroyed {
				t.Fatal("retired marker crossed channel reuse")
			}
		})
	}
}

// Both frames fit in the first buffered read. No additional socket activity
// should be needed to deliver the first notification after the listener ACK.
func TestWatchAckAndFirstEvent(t *testing.T) {
	events := make(chan Event, 2)
	w, peer := openTestWatch(t, events)
	done := make(chan error, 1)
	key := stringKey(t, "key")
	go func() { done <- w.Change(t.Context(), key, nil, 0, true, false, false) }()
	expectRequest(t, peer, "070b0a004203014c")
	writeTogether(t, peer, "07000a0042030364", "070d0a004102024c06154e036b6579034c0315412a044c03154129")
	check(t, <-done)
	select {
	case e := <-events:
		if e.ID != 2 || !bytes.Equal(e.Key, key) || !bytes.Equal(e.Old, wireBytes(t, "154129")) || !bytes.Equal(e.New, wireBytes(t, "15412a")) {
			t.Fatalf("wrong first event: %+v", e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("lost first notification after acknowledgement")
	}
}

func writeTogether(t *testing.T, peer *Session, bodies ...string) {
	t.Helper()
	var packet []byte
	for _, b := range bodies {
		frame, err := message(wireBytes(t, b)).frame()
		check(t, err)
		packet = append(packet, frame...)
	}
	n, err := peer.conn.Write(packet)
	check(t, err)
	if n != len(packet) {
		t.Fatal("short write")
	}
}

func TestLateCloseAcrossEnsure(t *testing.T) {
	cache, peer := pipeCache(t)
	s := cache.session
	s.retire(cache)
	done := make(chan error, 1)
	go func() { _, err := s.Ensure(t.Context(), "replacement"); done <- err }()
	expectRequest(t, peer, "020101004201")
	m := message(wireBytes(t, "020001004201"))
	check(t, m.field(3, "channel:7#NamedCacheProtocol"))
	respond(t, peer, m)
	expectRequest(t, peer, "000d03004202014107")
	// Late close belongs to the retired channel until acceptance. The
	// second close in the same read belongs to the replacement.
	writeTogether(t, peer, "0014040041070164", "000e04004202034107", "0014040041070164")
	check(t, <-done)
	replacement := s.caches["replacement"]
	if replacement == nil || replacement.destroyed || len(s.retired) != 0 {
		t.Fatal("retired notification crossed acceptance")
	}
	go func() { _, err := s.Ensure(t.Context(), "sibling"); done <- err }()
	expectRequest(t, peer, "020101004203")
	m = message(wireBytes(t, "020001004203"))
	check(t, m.field(3, "channel:8#NamedCacheProtocol"))
	respond(t, peer, m)
	expectRequest(t, peer, "000d03004204014108")
	respond(t, peer, wireBytes(t, "000e04004204034108"))
	check(t, <-done)
	if !replacement.destroyed || s.caches["sibling"].destroyed {
		t.Fatal("wrong generation received fresh notification")
	}
}

func TestBufferedRowsRetireWithHandle(t *testing.T) {
	h, _, peer := operationPeer(t)
	done := make(chan error, 1)
	n := 0
	go func() {
		done <- h.Query(t.Context(), object(61), false, func(k, v []byte) error { n++; h.Deactivate(); return nil })
	}()
	expectRequest(t, peer, "07290a004201")
	m := request(7, partial, namedCacheMin, 1)
	m.ints(2, entrySetFormat, 5, pofMap, 2)
	for _, key := range []string{"a", "b"} {
		m.binary(stringKey(t, key))
		m.binary(encoded(t, int32(42)).Bytes())
	}
	m.ints(7, pofNull, 8, pofNull)
	respond(t, peer, m)
	if err := <-done; !errors.Is(err, ErrReleased) || n != 1 {
		t.Fatalf("retired scan delivered %d rows: %v", n, err)
	}
}

func TestRetiredChannelBound(t *testing.T) {
	s, _ := newGeneration(t)
	for id := int64(1); id <= maxRetiredChannels+1; id++ {
		s.retire(&Cache{id: id})
	}
	if len(s.retired) != maxRetiredChannels || s.retired[0] != 2 || s.retired[maxRetiredChannels-1] != maxRetiredChannels+1 {
		t.Fatal("retired list must retain only recent channel identities")
	}
}

// RelayMembership observes complete frames before forwarding them. Only
// partial response bodies count towards the measured transfer sizes.
func RelayMembership(dst, src net.Conn, onQuery, onEvent func(), record func(int)) {
	s := newSession(src)
	for {
		frame, err := s.readFrame()
		if err != nil {
			return
		}
		d := decoder{Reader: bytes.NewReader(frame)}
		if ch, kind := d.number(32), d.number(32); ch > 0 && d.err == nil {
			switch {
			case kind == query && onQuery != nil:
				onQuery()
			case kind == mapEvent && onEvent != nil:
				onEvent()
			case kind == partial && record != nil:
				record(len(frame))
			}
		}
		if _, err = dst.Write(append(packed(nil, int64(len(frame))), frame...)); err != nil {
			return
		}
	}
}

func TestNoStorageNotification(t *testing.T) {
	for _, tc := range []struct {
		name, frame string
		version     int32
		valid       bool
	}{
		{"sibling", "08380a", 10, true},
		{"traced", "08380d0064", 13, true},
		{"unknown", "09380a", 10, false},
		{"wrong version", "08380b", 10, false},
		{"legacy trace", "08380a0064", 10, false},
		{"not a trace", "08380d004101", 13, false},
		{"extra property", "08380d00640164", 13, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, p := pipeCache(t)
			s := c.session
			s.profile.NamedCache = tc.version
			sibling := &Cache{session: s, id: 8, name: "idle"}
			s.caches[sibling.name] = sibling
			k, v := stringKey(t, "k"), encoded(t, "v").Bytes()
			done := make(chan error, 1)
			go func() { _, err := c.Put(t.Context(), k, v); done <- err }()
			expectRequest(t, p, "0705")
			if tc.valid {
				ack := request(7, 0, int64(tc.version), 1)
				ack.ints(3, pofNull)
				writeTogether(t, p, tc.frame, fmt.Sprintf("%x", []byte(ack)))
				check(t, <-done)
				if sibling.destroyed || c.destroyed || s.IsClosed() {
					t.Fatal("storage notification retired cache or session")
				}
			} else {
				respond(t, p, wireBytes(t, tc.frame))
				if err := <-done; !errors.Is(err, ErrUncertain) || !errors.Is(err, errWire) {
					t.Fatalf("unexpected response %v", err)
				}
			}
		})
	}
	events := make(chan Event, 1)
	w, p := openTestWatch(t, events)
	respond(t, p, wireBytes(t, "07380a"))
	if err := w.Wait(); !errors.Is(err, errNoStorage) || len(events) != 0 {
		t.Fatalf("expected gap without event, got %v and %d events", err, len(events))
	}
}
