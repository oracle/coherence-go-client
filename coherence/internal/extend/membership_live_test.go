/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"maps"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// Keep the foreground connection alive while breaking both dedicated watches.
// Block reconnects until the writer has changed membership in the gap.
type membershipRelay struct {
	net.Listener
	mu      sync.Mutex
	clients []net.Conn
	resume  chan struct{}
	sizes   []int
}

func measureMembership(t *testing.T, target string, onQuery, onEvent func()) *membershipRelay {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	r := &membershipRelay{Listener: l}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() { cancel(); l.Close(); wg.Wait() })
	wg.Go(func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			r.mu.Lock()
			r.clients = append(r.clients, c)
			blocked := r.resume
			r.mu.Unlock()
			wg.Go(func() {
				defer c.Close()
				if blocked != nil {
					select {
					case <-blocked:
					case <-ctx.Done():
						return
					}
				}
				proxy, err := (&net.Dialer{}).DialContext(ctx, "tcp4", target)
				if err != nil {
					return
				}
				defer proxy.Close()
				stop := context.AfterFunc(ctx, func() { c.Close(); proxy.Close() })
				defer stop()
				wg.Go(func() { defer proxy.Close(); extend.RelayMembership(proxy, c, onQuery, nil, nil) })
				extend.RelayMembership(c, proxy, nil, onEvent, func(n int) { r.mu.Lock(); r.sizes = append(r.sizes, n); r.mu.Unlock() })
			})
		}
	})
	return r
}

func (r *membershipRelay) interrupt(t *testing.T) func() {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.clients) != 3 {
		t.Fatalf("expected foreground, cache and view connections, got %d", len(r.clients))
	}
	r.resume = make(chan struct{})
	for _, c := range r.clients[1:] {
		check(t, c.Close())
	}
	return func() { close(r.resume) }
}

func (r *membershipRelay) measure() (int, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, size := range r.sizes {
		n += size
	}
	pages := len(r.sizes)
	r.sizes = nil
	return n, pages
}

func testMembership(t *testing.T, ctx context.Context, target string, writer *coherence.Session) {
	relay := measureMembership(t, target, nil, nil)
	session, err := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithAddress(relay.Addr().String()), coherence.WithPlainText(), coherence.WithFormat("pof"))
	check(t, err)
	defer session.Close()
	m, err := coherence.GetNamedCache[int32, string](session, "pages", coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 10, InvalidationStrategy: coherence.ListenAllInvalidate}))
	check(t, err)
	defer m.Release()
	rows := map[int32]bool{}
	var first int32
	for entry := range m.EntrySet(ctx) {
		check(t, entry.Err)
		if len(entry.Value) < 4096 || rows[entry.Key] {
			t.Fatalf("bad row %d", entry.Key)
		}
		rows[entry.Key] = true
		first = entry.Key
	}
	bytes, pages := relay.measure()
	if len(rows) != 257 || bytes < 1<<20 || pages < 2 {
		t.Fatalf("bad image rows=%d bytes=%d pages=%d", len(rows), bytes, pages)
	}
	verify := func(label string, got map[int32]bool) {
		t.Helper()
		n, parts := relay.measure()
		if !maps.Equal(rows, got) || n == 0 || n > 16<<10 {
			t.Fatalf("%s rows=%d bytes=%d fragments=%d", label, len(got), n, parts)
		}
		t.Logf("%s: %d keys, %d partial response bytes vs %d for full entries", label, len(got), n, bytes)
	}
	for label, read := range map[string]func() <-chan *coherence.StreamedKey[int32]{
		"keys":     func() <-chan *coherence.StreamedKey[int32] { return m.KeySet(ctx) },
		"filtered": func() <-chan *coherence.StreamedKey[int32] { return m.KeySetFilter(ctx, filters.Always()) },
	} {
		got := map[int32]bool{}
		for item := range read() {
			check(t, item.Err)
			got[item.Key] = true
		}
		verify(label, got)
	}
	keys, err := coherence.NewContinuousKeySet(ctx, m, filters.Always(), coherence.WithViewRecovery(15*time.Second, 10))
	check(t, err)
	defer keys.Close()
	next, stop := iter.Pull2(keys.Changes(ctx, 512, 1<<20))
	defer stop()
	image := func(label string) {
		t.Helper()
		got := map[int32]bool{}
		for {
			e, err, ok := next()
			check(t, err)
			if !ok || e.Generation != keys.Status().Generation {
				t.Fatal("wrong view generation")
			}
			if e.Kind == coherence.ViewSynchronized {
				break
			}
			if e.Kind != coherence.ViewInsert || got[e.Key] || e.NewValue != nil {
				t.Fatalf("bad membership event: %+v", e)
			}
			got[e.Key] = true
		}
		verify(label, got)
	}
	image("initial view")
	_, err = m.Get(ctx, first)
	check(t, err)
	if m.GetNearCacheStats().Size() != 1 {
		t.Fatal("cold front")
	}
	w, err := coherence.GetNamedMap[int32, string](writer, "pages")
	check(t, err)
	defer w.Release()
	prev := keys.Status().Generation
	resume := relay.interrupt(t)
	reset, err, ok := next()
	check(t, err)
	if !ok || reset.Kind != coherence.ViewReset || reset.Generation != prev {
		t.Fatal("expected gap marker")
	}
	if _, e := keys.Snapshot(); !errors.Is(e, coherence.ErrViewUnavailable) {
		t.Fatalf("visible image during gap: %v", e)
	}
	for until := time.Now().Add(3 * time.Second); m.GetNearCacheStats().Size() != 0; {
		if time.Now().After(until) {
			t.Fatal("warm front survived gap")
		}
		time.Sleep(time.Millisecond)
	}
	old, err := w.Remove(ctx, first)
	check(t, err)
	if old == nil {
		t.Fatal("missing original value")
	}
	_, err = w.Put(ctx, -1, *old)
	check(t, err)
	delete(rows, first)
	rows[-1] = true
	resume()
	image("recovered view")
	if keys.Status().Generation <= prev || keys.Status().ResyncCount != 1 {
		t.Fatalf("no rebuild %+v", keys.Status())
	}
	if stale, e := m.Get(ctx, first); e != nil || stale != nil {
		t.Fatalf("stale cached hit: %v", e)
	}
	// Restore the entry fixture before processor tests.
	_, err = w.Remove(ctx, -1)
	check(t, err)
	_, err = w.Put(ctx, first, *old)
	check(t, err)
	keys.Close()
	big, err := coherence.GetNamedMap[string, int32](session, "large-keys")
	check(t, err)
	defer big.Release()
	relay.measure()
	suffix := strings.Repeat("y", 4096)
	seen := map[string]bool{}
	for k := range big.KeySetFilter(ctx, filters.Always()) {
		check(t, k.Err)
		if !strings.HasSuffix(k.Key, suffix) || seen[k.Key] {
			t.Fatal("invalid large key")
		}
		seen[k.Key] = true
	}
	total, fragments := relay.measure()
	if len(seen) != 257 || fragments < 2 || total < 1<<20 {
		t.Fatalf("large keys %d across %d responses, %d bytes", len(seen), fragments, total)
	}
	t.Logf("257 large keys across %d partial responses", fragments)
}

// Both keys route to the same partition, as checked by ReadyPeer. Even a
// proxy which skips empty partitions can return an absent key for a fully
// indexed InKeySet keys-only query.
func testRestrictedMembership(t *testing.T, ctx context.Context, target string, writer *coherence.Session) {
	t.Helper()
	const missing, nullable = "absent-355", "nullable"
	m, err := coherence.GetNamedCache[string, pof.RawValue](writer, "available")
	check(t, err)
	defer m.Release()
	null := encoded(t, nil)
	_, err = m.Put(ctx, nullable, null)
	check(t, err)
	for _, extracted := range []bool{false, true} {
		testDirtyMembership(t, ctx, target, m, nullable, missing, extracted)
	}
	keys := []string{}
	for row := range m.KeySetFilter(ctx, filters.InKeySet(filters.Always(), nullable, missing)) {
		check(t, row.Err)
		keys = append(keys, row.Key)
	}
	if len(keys) != 1 || keys[0] != nullable {
		t.Errorf("restricted keys %v", keys)
	}
	value, found, err := m.Lookup(ctx, nullable)
	check(t, err)
	if !found || value == nil || !bytes.Equal(value.Bytes(), null.Bytes()) {
		t.Fatal("lost mapped null")
	}
	t.Log("same-partition restricted keys, key and extracted view repairs checked")
}

func testDirtyMembership(t *testing.T, ctx context.Context, target string, m coherence.NamedCache[string, pof.RawValue], nullable, missing string, extracted bool) {
	t.Helper()
	_, err := m.Put(ctx, missing, encoded(t, int32(5)))
	check(t, err)

	// Let the two subscriptions complete. Force a deletion on the independent
	// writer while the initial Query is in flight and forward the notification
	// before its response. The view must reconcile the deleted key before use.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	changed := make(chan struct{})
	deleted := make(chan error, 1)
	before := sync.OnceFunc(func() {
		old, e := m.Remove(ctx, missing)
		if e == nil && old == nil {
			e = errors.New("missing original mapping")
		}
		deleted <- e
		if e == nil {
			select {
			case <-changed:
			case <-ctx.Done():
			}
		}
	})
	relay := measureMembership(t, target, before, sync.OnceFunc(func() { close(changed) }))
	reader, err := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithAddress(relay.Addr().String()), coherence.WithPlainText(), coherence.WithFormat("pof"))
	check(t, err)
	defer reader.Close()
	source, err := coherence.GetNamedMap[string, pof.RawValue](reader, "available")
	check(t, err)
	var view interface {
		ContainsKey(string) (bool, error)
		Status() coherence.ViewStatus
		Close()
	}
	expected := 2 // membership scan and restricted repair
	if extracted {
		expected = 4 // each followed by the corresponding extraction
		view, err = coherence.NewExtractedQueryCache(ctx, source, filters.Always(), extractors.Identity[int32]())
	} else {
		view, err = coherence.NewContinuousKeySet(ctx, source, filters.Always())
	}
	check(t, err)
	defer view.Close()
	select {
	case e := <-deleted:
		check(t, e)
	default:
		t.Fatal("missing bootstrap deletion")
	}
	_, responses := relay.measure()
	if responses != expected || view.Status().QueueHighWater == 0 {
		t.Fatalf("expected initial image and dirty repair, got %d responses, status %+v", responses, view.Status())
	}
	for _, k := range []string{nullable, missing} {
		ok, e := view.ContainsKey(k)
		check(t, e)
		if ok != (k == nullable) {
			t.Errorf("extracted=%v repaired membership %s=%v", extracted, k, ok)
		}
	}
}
