/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"fmt"
	"os"
	"testing"
	"time"

	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
)

// Delay the real successful response while forwarding server events. A
// later peer mutation must win on both handles sharing the session/cache.
func TestLiveNearWriteFreshness(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the isolated storage and proxy fixture")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"/"+store, func(t *testing.T) { liveNearWrite(t, address, format, store) })
		}
	}
}

func liveNearWrite(t *testing.T, address, format, store string) {
	ctx, barrier, session, m, peer := nearSessions[int32](t, address, store, "map", format, c.ListenAll)
	barrier.writes.Store(true)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	sibling, err := c.GetNamedCache[string, int32](session, m.Name(), c.WithNearCache(&c.NearCacheOptions{HighUnits: 32}))
	check(err)
	defer func() { check(peer.Destroy(ctx)) }()
	events := make(chan string, 64)
	for i, cache := range []c.NamedMap[string, int32]{m, sibling} {
		check(cache.AddListener(ctx, c.NewMapListener[string, int32]().OnAny(func(e c.MapEvent[string, int32]) {
			key, err := e.Key()
			value, valueErr := e.NewValue()
			var event string
			if err != nil || valueErr != nil || key == nil {
				event = "invalid"
			} else if value == nil {
				event = *key + ":absent"
			} else {
				event = fmt.Sprintf("%s:%d", *key, *value)
			}
			events <- fmt.Sprintf("%d/%s", i, event)
		})))
	}
	expect := func(want string) {
		t.Helper()
		// v0 handles have independent event streams. Wait for each
		// callback before asserting either front's refreshed value.
		pending := map[string]bool{"0/" + want: true, "1/" + want: true}
		for range 2 {
			select {
			case got := <-events:
				if !pending[got] {
					t.Fatalf("unexpected or repeated event %s, want %s", got, want)
				}
				delete(pending, got)
			case <-time.After(4 * time.Second):
				t.Fatal("missing event", want)
			}
		}
	}
	put := func(key string, value int32) {
		t.Helper()
		_, err := peer.Put(ctx, key, value)
		check(err)
		expect(fmt.Sprintf("%s:%d", key, value))
	}
	read := func(key string, want *int32) {
		t.Helper()
		for _, cache := range []c.NamedMap[string, int32]{m, sibling} {
			got, err := cache.Get(ctx, key)
			check(err)
			if (got == nil) != (want == nil) || got != nil && *got != *want {
				t.Fatalf("%s read %s, want %s", key, nearWriteValue(got), nearWriteValue(want))
			}
		}
	}
	var keys c.Serializer[string] = c.NewSerializer[string]("json")
	var values c.Serializer[int32] = c.NewSerializer[int32]("json")
	if format == "pof" {
		keys, values = pof.NewKeySerializer[string](nil), pof.NewSerializer[int32](nil)
	}
	key, err := keys.Serialize("k")
	check(err)
	observer := v0.NewNamedCacheServiceClient(barrier.conn)
	observe := func(want *int32) {
		t.Helper()
		result, err := observer.Get(ctx, &v0.GetRequest{Cache: m.Name(), Format: format, Key: key})
		check(err)
		if result.GetPresent() != (want != nil) {
			t.Fatal("raw presence mismatch", result)
		}
		if want != nil {
			frame, err := values.Serialize(*want)
			check(err)
			if !bytes.Equal(result.GetValue(), frame) {
				t.Fatalf("raw value %x, want %x", result.GetValue(), frame)
			}
		}
	}
	initial, current, unrelated := int32(10), int32(30), int32(77)
	put("u", unrelated)
	read("u", &unrelated)
	for _, operation := range []string{"put", "bulk", "replace"} {
		for _, deleted := range []bool{false, true} {
			put("k", initial)
			read("k", &initial)
			held := make(chan func() error, 1)
			barrier.next <- held
			done := make(chan error, 1)
			go func() {
				var err error
				switch operation {
				case "put":
					var previous *int32
					previous, err = m.Put(ctx, "k", int32(20))
					if err == nil && (previous == nil || *previous != initial) {
						err = fmt.Errorf("changed previous value %v", previous)
					}
				case "bulk":
					err = m.PutAll(ctx, map[string]int32{"k": 20})
				case "replace":
					var matched bool
					matched, err = m.ReplaceMapping(ctx, "k", initial, 20)
					if err == nil && !matched {
						err = fmt.Errorf("lost matching replace outcome")
					}
				}
				done <- err
			}()
			var resume func() error
			select {
			case resume = <-held:
			case err := <-done:
				t.Fatal("write reply bypassed barrier", err)
			case <-time.After(4 * time.Second):
				t.Fatal("no held write reply")
			}
			expect("k:20")
			want := &current
			if deleted {
				_, err = peer.Remove(ctx, "k")
				check(err)
				expect("k:absent")
				want = nil
			} else {
				put("k", current)
			}
			read("k", want)
			check(resume())
			check(<-done)
			observe(want)
			read("k", want)
			before := m.GetNearCacheStats().GetCacheHits() + sibling.GetNearCacheStats().GetCacheHits()
			read("u", &unrelated)
			if m.GetNearCacheStats().GetCacheHits()+sibling.GetNearCacheStats().GetCacheHits() != before+2 {
				t.Fatal("targeted write evicted an unrelated key")
			}
			t.Logf("delayed %s, deleted=%t: exact raw value and both fronts", operation, deleted)
		}
	}
	put("k", initial)
	read("k", &initial)
	put("k", current)
	before := m.GetNearCacheStats().GetCacheHits() + sibling.GetNearCacheStats().GetCacheHits()
	read("k", &current)
	if m.GetNearCacheStats().GetCacheHits()+sibling.GetNearCacheStats().GetCacheHits() != before+2 {
		t.Fatal("peer event no longer refreshes resident entries")
	}
}

func nearWriteValue(value *int32) string {
	if value == nil {
		return "absent"
	}
	return fmt.Sprint(*value)
}
