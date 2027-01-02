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
