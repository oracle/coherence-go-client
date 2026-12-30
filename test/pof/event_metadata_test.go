/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

type metadataEvent = coherence.MapEvent[string, int32]

func TestLiveEventMetadata(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"pof", "java"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				t.Run("projected", func(t *testing.T) { checkProjectedEvents(t, address, format, store) })
				for _, kind := range []string{"priming", "key", "filter"} {
					t.Run(kind, func(t *testing.T) {
						t.Parallel()
						checkEventMetadata(t, address, format, store, kind)
					})
				}
			})
		}
	}
}

func checkEventMetadata(t *testing.T, address, format, store, kind string) {
	t.Helper()
	g := gomega.NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	local, relay := startGapRelay(t, address, nil)
	open := func(addr string) *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		t.Cleanup(s.Close)
		checkNegotiated(t, s, format)
		return s
	}
	reader := open(local)
	name := store + "-metadata-" + uuid.NewString()
	var options []func(*coherence.CacheOptions)
	if kind == "filter" {
		options = append(options, coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 10, InvalidationStrategy: coherence.ListenAllInvalidate}))
	}
	m, err := coherence.GetNamedCache[string, int32](reader, name, options...)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	peer, err := coherence.GetNamedCache[string, int32](open(address), name)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	listen := func() (coherence.MapListener[string, int32], chan metadataEvent) {
		events := make(chan metadataEvent, 16)
		l := coherence.NewMapListener[string, int32]().OnAny(func(e metadataEvent) { events <- e })
		return l, events
	}
	expect := func(events chan metadataEvent, typ coherence.MapEventType, prime, expired bool) metadataEvent {
		t.Helper()
		var e metadataEvent
		g.Eventually(events, 6*time.Second).Should(gomega.Receive(&e))
		g.Expect(e.Type()).To(gomega.Equal(typ))
		g.Expect(e.IsPriming()).To(gomega.Equal(prime))
		g.Expect(e.IsSynthetic()).To(gomega.Equal(expired || prime))
		if reader.GetProtocolVersion() == 0 {
			_, err := e.IsExpired()
			g.Expect(err).To(gomega.MatchError(coherence.ErrNotSupported))
		} else {
			g.Expect(e.IsExpired()).To(gomega.Equal(expired))
		}
		g.Expect(e.Key()).To(gomega.HaveValue(gomega.Equal("k")))
		return e
	}
	put := func(n int32) {
		t.Helper()
		_, err := peer.Put(ctx, "k", n)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	// Lose the next update before client dispatch. A different key's ACK
	// establishes that every retained subscription has finished restoring.
	reconnect := func(n int32) {
		t.Helper()
		before := relay.opened.Load()
		relay.generation.Add(1)
		put(n)
		g.Eventually(relay.opened.Load, 6*time.Second).Should(gomega.BeNumerically(">", before))
		barrier := coherence.NewMapListener[string, int32]()
		g.Eventually(func() error {
			err := m.AddKeyListener(ctx, barrier, "marker")
			if err != nil && !errors.Is(err, coherence.ErrListenerUnavailable) {
				return gomega.StopTrying("listener barrier failed").Wrap(err)
			}
			return err
		}, 6*time.Second).Should(gomega.Succeed())
		g.Expect(m.RemoveKeyListener(ctx, barrier, "marker")).To(gomega.Succeed())
	}

	full, values := listen()
	if kind == "priming" {
		put(10)
		full.SetPriming()
		g.Expect(m.AddKeyListener(ctx, full, "k")).To(gomega.Succeed())
		current := func(n int32, prime bool) {
			t.Helper()
			e := expect(values, coherence.EntryUpdated, prime, false)
			g.Expect(e.NewValue()).To(gomega.HaveValue(gomega.Equal(n)))
		}
		current(10, true)
		put(11)
		current(11, false)
		reconnect(12)
		current(12, true)
		put(13)
		current(13, false)
		g.Expect(m.RemoveKeyListener(ctx, full, "k")).To(gomega.Succeed())
		return
	}

	lite, flags := listen()
	predicate := filters.Always()
	if kind == "key" {
		g.Expect(m.AddKeyListenerLite(ctx, lite, "k")).To(gomega.Succeed())
	} else {
		g.Expect(m.AddFilterListenerLite(ctx, lite, predicate)).To(gomega.Succeed())
	}
	withoutValues := func(typ coherence.MapEventType, expired bool) {
		t.Helper()
		e := expect(flags, typ, false, expired)
		g.Expect(e.NewValue()).To(gomega.BeNil())
		g.Expect(e.OldValue()).To(gomega.BeNil())
	}
	_, err = peer.PutWithExpiry(ctx, "k", 12, time.Second)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	withoutValues(coherence.EntryInserted, false)
	withoutValues(coherence.EntryDeleted, true)
	g.Expect(peer.ContainsKey(ctx, "k")).To(gomega.BeFalse())
	put(13)
	withoutValues(coherence.EntryInserted, false)
	if kind == "filter" {
		g.Expect(m.Get(ctx, "k")).To(gomega.HaveValue(gomega.Equal(int32(13))))
		g.Expect(m.GetNearCacheStats().Size()).To(gomega.BeNumerically("==", 1))
	}
	_, err = peer.Remove(ctx, "k")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	withoutValues(coherence.EntryDeleted, false)
	if kind == "key" {
		g.Expect(m.AddKeyListener(ctx, full, "k")).To(gomega.Succeed())
	} else {
		g.Expect(m.GetNearCacheStats().Size()).To(gomega.BeZero())
		g.Expect(m.AddFilterListener(ctx, full, predicate)).To(gomega.Succeed())
	}
	shared := func(typ coherence.MapEventType, expired bool) {
		t.Helper()
		expect(flags, typ, false, expired)
		e := expect(values, typ, false, expired)
		if typ == coherence.EntryDeleted {
			old := int32(16)
			if expired {
				old = 15
			}
			g.Expect(e.OldValue()).To(gomega.HaveValue(gomega.Equal(old)))
			g.Expect(e.NewValue()).To(gomega.BeNil())
		}
	}
	put(14)
	shared(coherence.EntryInserted, false)
	reconnect(141)
	_, err = peer.PutWithExpiry(ctx, "k", 15, time.Second)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	shared(coherence.EntryUpdated, false)
	shared(coherence.EntryDeleted, true)
	put(16)
	shared(coherence.EntryInserted, false)
	_, err = peer.Remove(ctx, "k")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	shared(coherence.EntryDeleted, false)
	if kind == "key" {
		g.Expect(m.RemoveKeyListener(ctx, lite, "k")).To(gomega.Succeed())
		g.Expect(m.RemoveKeyListener(ctx, full, "k")).To(gomega.Succeed())
	} else {
		g.Expect(m.RemoveFilterListener(ctx, lite, predicate)).To(gomega.Succeed())
		g.Expect(m.RemoveFilterListener(ctx, full, predicate)).To(gomega.Succeed())
	}
	g.Expect(values).To(gomega.BeEmpty())
	g.Expect(flags).To(gomega.BeEmpty())
}

func checkProjectedEvents(t *testing.T, address, format, store string) {
	t.Helper()
	g := gomega.NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	local, relay := startGapRelay(t, address, nil)
	name := store + "-project-" + uuid.NewString()
	get := func(addr string) (*coherence.Session, coherence.NamedCache[string, string]) {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		t.Cleanup(s.Close)
		checkNegotiated(t, s, format)
		var options []func(*coherence.CacheOptions)
		if format == "pof" && addr == local {
			options = append(options, coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 4}))
		}
		m, err := coherence.GetNamedCache[string, string](s, name, options...)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		return s, m
	}
	s, m := get(local)
	_, peer := get(address)
	put := func(v string) {
		t.Helper()
		_, err := peer.Put(ctx, "k", v)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	// Drain the seed event before warming the front. An insert in
	// flight during the first Get intentionally revokes that fill.
	seed := make(chan struct{}, 1)
	ordinary := make(chan coherence.MapEvent[string, string], 16)
	all := coherence.NewMapListener[string, string]().
		OnInserted(func(coherence.MapEvent[string, string]) { seed <- struct{}{} }).
		OnUpdated(func(e coherence.MapEvent[string, string]) { ordinary <- e })
	g.Expect(m.AddListener(ctx, all)).To(gomega.Succeed())
	put("one")
	g.Eventually(seed, 5*time.Second).Should(gomega.Receive())
	read := func(value string, hit bool) {
		t.Helper()
		if format != "pof" {
			return
		}
		stats := m.GetNearCacheStats()
		before := stats.GetCacheHits()
		g.Expect(m.Get(ctx, "k")).To(gomega.HaveValue(gomega.Equal(value)))
		g.Expect(stats.GetCacheHits() > before).To(gomega.Equal(hit), "read %q, %v", value, stats)
	}
	read("one", false)
	type result struct {
		event coherence.ProjectedEvent[string, int32]
		err   error
	}
	projected := make(chan result, 16)
	sub, err := coherence.ListenProjected(ctx, m, nil, extractors.Extract[int32]("length()"), func(e coherence.ProjectedEvent[string, int32], err error) {
		projected <- result{e, err}
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	raw := make(chan coherence.MapEvent[string, string], 16)
	key := coherence.NewMapListener[string, string]().OnUpdated(func(e coherence.MapEvent[string, string]) { raw <- e })
	g.Expect(m.AddKeyListener(ctx, key, "k")).To(gomega.Succeed())
	change := func(old, value string, active bool) {
		t.Helper()
		put(value)
		for _, ch := range []chan coherence.MapEvent[string, string]{raw, ordinary} {
			var e coherence.MapEvent[string, string]
			g.Eventually(ch, 5*time.Second).Should(gomega.Receive(&e))
			g.Expect(e.NewValue()).To(gomega.HaveValue(gomega.Equal(value)))
			g.Expect(e.OldValue()).To(gomega.HaveValue(gomega.Equal(old)))
		}
		if active {
			var got result
			g.Eventually(projected, 5*time.Second).Should(gomega.Receive(&got))
			g.Expect(got.err).NotTo(gomega.HaveOccurred())
			g.Expect(got.event.Key).To(gomega.Equal("k"))
			g.Expect(got.event.Type).To(gomega.Equal(coherence.EntryUpdated))
			g.Expect(got.event.Old).To(gomega.HaveValue(gomega.Equal(int32(len(old)))))
			g.Expect(got.event.New).To(gomega.HaveValue(gomega.Equal(int32(len(value)))))
			g.Expect(got.event.Priming || got.event.Synthetic).To(gomega.BeFalse())
			if s.GetProtocolVersion() == 0 {
				g.Expect(got.event.Expired).To(gomega.BeNil())
			} else {
				g.Expect(got.event.Expired).To(gomega.HaveValue(gomega.BeFalse()))
			}
		}
		// A length projection must never replace the original string.
		read(value, true)
	}
	change("one", "three", true)
	before := relay.opened.Load()
	relay.generation.Add(1)
	put("missed")
	g.Eventually(relay.opened.Load, 6*time.Second).Should(gomega.BeNumerically(">", before))
	barrier := coherence.NewMapListener[string, string]()
	g.Eventually(func() error {
		err := m.AddKeyListener(ctx, barrier, "marker")
		if err != nil && !errors.Is(err, coherence.ErrListenerUnavailable) {
			return gomega.StopTrying("projection recovery failed").Wrap(err)
		}
		return err
	}, 6*time.Second).Should(gomega.Succeed())
	g.Expect(m.RemoveKeyListener(ctx, barrier, "marker")).To(gomega.Succeed())
	read("missed", false)
	change("missed", "two", true)
	g.Expect(sub.Close(ctx)).To(gomega.Succeed())
	g.Expect(sub.Close(ctx)).To(gomega.Succeed())
	change("two", "after", false)
	change("after", "last", false)
	g.Expect(projected).To(gomega.BeEmpty())
	g.Expect(raw).To(gomega.BeEmpty())
	g.Expect(ordinary).To(gomega.BeEmpty())
	g.Expect(m.RemoveListener(ctx, all)).To(gomega.Succeed())
	g.Expect(m.RemoveKeyListener(ctx, key, "k")).To(gomega.Succeed())
	g.Expect(peer.Destroy(ctx)).To(gomega.Succeed())
}
