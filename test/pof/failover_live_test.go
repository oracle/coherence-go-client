/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

type endpointHandle struct {
	name                 string
	m                    coherence.NamedMap[string, int32]
	key, filter, removed chan coherence.MapEvent[string, int32]
	overflow             atomic.Int32
}

func (h *endpointHandle) listener(ch chan coherence.MapEvent[string, int32]) coherence.MapListener[string, int32] {
	return coherence.NewMapListener[string, int32]().OnUpdated(func(e coherence.MapEvent[string, int32]) {
		select {
		case ch <- e:
		default:
			h.overflow.Add(1)
		}
	})
}

type endpointSession struct {
	s        *coherence.Session
	protocol int32
	format   string
	down, up chan struct{}
	overflow atomic.Int32
}

// The runner keeps storage/NameService alive and replaces the real proxy twice.
// No session, handle, resolver or listener is recreated by this test.
func TestLiveEndpointFailover(t *testing.T) {
	ns := os.Getenv("GO_FAILOVER_NS")
	if ns == "" {
		t.Skip("requires interop.py --failover-only")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	input := make(chan string)
	go func() {
		defer close(input)
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			select {
			case input <- scanner.Text():
			case <-ctx.Done():
				return
			}
		}
	}()
	peer := func(t *testing.T, command string) string {
		t.Helper()
		fmt.Println("PEER", command)
		select {
		case line, ok := <-input:
			if !ok {
				t.Fatal("coordinator closed input")
			}
			return line
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return ""
		}
	}
	wait := func(ch <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal("missing", what, ctx.Err())
		}
	}
	endpoint := os.Getenv("GO_FAILOVER_ENDPOINT")
	addresses, err := coherence.NsLookupGrpcAddresses(ns)
	if err != nil || len(addresses) != 1 || addresses[0] != endpoint {
		t.Fatalf("initial discovery %v: %v; want only %s", addresses, err, endpoint)
	}
	var sessions []*endpointSession
	var handles []*endpointHandle
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			s, err := coherence.NewSession(ctx, coherence.WithAddress("coherence:///"+ns), coherence.WithPlainText(),
				coherence.WithFormat(format), coherence.WithReadyTimeout(30*time.Second), coherence.WithRequestTimeout(15*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			checkNegotiated(t, s, format)
			c := &endpointSession{s: s, protocol: s.GetProtocolVersion(), format: format, down: make(chan struct{}, 8), up: make(chan struct{}, 8)}
			s.AddSessionLifecycleListener(coherence.NewSessionLifecycleListener().
				OnDisconnected(func(coherence.SessionLifecycleEvent) {
					select {
					case c.down <- struct{}{}:
					default:
						c.overflow.Add(1)
					}
				}).
				OnReconnected(func(coherence.SessionLifecycleEvent) {
					select {
					case c.up <- struct{}{}:
					default:
						c.overflow.Add(1)
					}
				}))
			sessions = append(sessions, c)
			for _, kind := range []string{"map", "cache"} {
				name := store + "-failover-" + format + "-" + kind
				var m coherence.NamedMap[string, int32]
				if kind == "map" {
					m, err = coherence.GetNamedMap[string, int32](s, name)
				} else {
					m, err = coherence.GetNamedCache[string, int32](s, name)
				}
				if err != nil {
					t.Fatal(err)
				}
				if peer(t, "put "+name+" a 10") != "10" {
					t.Fatal("wrong seed confirmation")
				}
				h := &endpointHandle{name: name, m: m, key: make(chan coherence.MapEvent[string, int32], 8), filter: make(chan coherence.MapEvent[string, int32], 8), removed: make(chan coherence.MapEvent[string, int32], 8)}
				if err = m.AddKeyListener(ctx, h.listener(h.key), "a"); err != nil {
					t.Fatal(err)
				}
				if err = m.AddFilterListener(ctx, h.listener(h.filter), filters.Always()); err != nil {
					t.Fatal(err)
				}
				removed := h.listener(h.removed)
				if err = m.AddKeyListener(ctx, removed, "a"); err != nil {
					t.Fatal(err)
				}
				if err = m.RemoveKeyListener(ctx, removed, "a"); err != nil {
					t.Fatal(err)
				}
				handles = append(handles, h)
			}
		}
	}
	seen := map[string]bool{endpoint: true}
	previous := int32(10)
	for generation := 0; generation < 3; generation++ {
		if generation > 0 {
			endpoint = peer(t, "rotate")
			if endpoint == "" || seen[endpoint] {
				t.Fatal("proxy endpoint was reused", endpoint)
			}
			seen[endpoint] = true
			for _, c := range sessions {
				wait(c.down, "disconnect")
				wait(c.up, "reconnect")
			}
		}
		addresses, err := coherence.NsLookupGrpcAddresses(ns)
		if err != nil || len(addresses) != 1 || addresses[0] != endpoint {
			t.Fatalf("discovery %v: %v; want only %s", addresses, err, endpoint)
		}
		for _, c := range sessions {
			if c.overflow.Load() != 0 || c.s.IsClosed() || c.s.GetProtocolVersion() != c.protocol || c.s.GetOptions().Format != c.format {
				t.Fatal("session protocol/format changed")
			}
		}
		next := int32(11 + generation)
		for _, h := range handles {
			t.Run(fmt.Sprintf("generation-%d/%s", generation, h.name), func(t *testing.T) {
				value, err := h.m.Get(ctx, "a")
				if err != nil || value == nil || *value != previous {
					t.Fatalf("retained get %v: %v; want %d", value, err, previous)
				}
				if peer(t, fmt.Sprintf("put %s a %d", h.name, next)) != strconv.Itoa(int(next)) {
					t.Fatal("wrong writer confirmation")
				}
				for _, ch := range []chan coherence.MapEvent[string, int32]{h.key, h.filter} {
					select {
					case e := <-ch:
						key, ke := e.Key()
						old, oe := e.OldValue()
						current, ce := e.NewValue()
						if ke != nil || oe != nil || ce != nil || key == nil || *key != "a" || old == nil || *old != previous || current == nil || *current != next {
							t.Fatalf("unexpected event: %v", e)
						}
					case <-ctx.Done():
						t.Fatal("missing fresh update", ctx.Err())
					}
				}
				value, err = h.m.Get(ctx, "a")
				if err != nil || value == nil || *value != next {
					t.Fatal("post-event get", value, err)
				}
			})
		}
		if t.Failed() {
			return
		}
		// Listener dispatch is asynchronous. Observe a bounded quiet interval for
		// every handle, including the final generation, before accepting the phase.
		quiet := time.NewTimer(250 * time.Millisecond)
		tick := time.NewTicker(10 * time.Millisecond)
	observe:
		for {
			for _, h := range handles {
				if len(h.key) != 0 || len(h.filter) != 0 || len(h.removed) != 0 || h.overflow.Load() != 0 {
					quiet.Stop()
					tick.Stop()
					t.Fatal("duplicate, removed-owner or overflowed event", h.name)
				}
			}
			select {
			case <-quiet.C:
				break observe
			case <-tick.C:
			case <-ctx.Done():
				quiet.Stop()
				tick.Stop()
				t.Fatal(ctx.Err())
			}
		}
		tick.Stop()
		// Sweep once more when the timer wins; callbacks may have queued since
		// the preceding tick, including during the final generation.
		for _, h := range handles {
			if len(h.key) != 0 || len(h.filter) != 0 || len(h.removed) != 0 || h.overflow.Load() != 0 {
				t.Fatal("late duplicate, removed-owner or overflowed event", h.name)
			}
		}
		for _, c := range sessions {
			if c.overflow.Load() != 0 {
				t.Fatal("lifecycle callback overflow")
			}
		}
		fmt.Printf("FAILOVER {\"generation\":%d,\"endpoint\":%q,\"handles\":%d}\n", generation, endpoint, len(handles))
		previous = next
	}
}
