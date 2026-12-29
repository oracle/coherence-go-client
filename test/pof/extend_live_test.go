/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	"github.com/oracle/coherence-go-client/v2/test/internal/indexcheck"
)

func TestLiveExtendControls(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				g := gomega.NewWithT(t)
				ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
				defer cancel()
				name := store + "-controls-" + uuid.NewString()
				local, relay := startGapRelay(t, address, nil)
				open := func(addr, wire string) coherence.NamedCache[string, int32] {
					s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat(wire))
					g.Expect(err).NotTo(gomega.HaveOccurred())
					t.Cleanup(s.Close)
					checkNegotiated(t, s, wire)
					m, err := coherence.GetNamedCache[string, int32](s, name)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					return m
				}
				m, peer := open(local, format), open(address, "json")
				defer func() { g.Expect(m.Destroy(ctx)).To(gomega.Succeed()) }()
				t.Run("priority", func(t *testing.T) {
					g := gomega.NewWithT(t)
					id := extractors.Identity[int32]()
					g.Expect(m.PutAll(ctx, map[string]int32{"a": 1, "b": 11, "c": 12})).To(gomega.Succeed())
					g.Expect(indexcheck.CheckKeys(ctx, m, filters.Priority(-1, 5000, 1, filters.Greater(id, 10)), "b", "c")).To(gomega.Succeed())
					p := processors.Priority(-1, 5000, 1, processors.ExtractWith(id))
					v, err := coherence.Invoke[string, int32, int32](ctx, m, "c", p)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					g.Expect(v).To(gomega.HaveValue(gomega.Equal(int32(12))))
				})
				t.Run("conditional", func(t *testing.T) {
					g := gomega.NewWithT(t)
					id := extractors.Identity[int32]()
					predicate := filters.Greater(id, 10)
					// An excluded row makes the index partial. The recorder must
					// find the ordered index, then scan the residual candidates.
					partial := func(want ...string) {
						t.Helper()
						cost, err := indexcheck.Observe(ctx, m, peer, predicate, "", indexcheck.Ordered, 3, want...)
						g.Expect(err).NotTo(gomega.HaveOccurred())
						g.Expect(cost).To(gomega.Equal(indexcheck.Cost{Retained: 3, Scanned: 3, ScanMatches: 2}))
					}
					for _, forward := range []bool{false, true} {
						g.Expect(m.PutAll(ctx, map[string]int32{"a": 1, "b": 11, "c": 12})).To(gomega.Succeed())
						g.Expect(coherence.AddConditionalIndex(ctx, m, predicate, id, true, forward)).To(gomega.Succeed())
						partial("b", "c")
						g.Expect(m.PutAll(ctx, map[string]int32{"a": 13, "c": 2})).To(gomega.Succeed())
						partial("a", "b")
						g.Expect(coherence.RemoveConditionalIndex(ctx, m, predicate, id, forward)).To(gomega.Succeed())
						g.Expect(indexcheck.Check(ctx, m, peer, predicate, "", indexcheck.Absent, 3, "a", "b")).To(gomega.Succeed())
					}
				})
				t.Run("events", func(t *testing.T) {
					g := gomega.NewWithT(t)
					source, err := coherence.GetNamedCache[string, string](m.GetSession(), name+"-events")
					g.Expect(err).NotTo(gomega.HaveOccurred())
					writer, err := coherence.GetNamedCache[string, string](peer.GetSession(), name+"-events")
					g.Expect(err).NotTo(gomega.HaveOccurred())
					t.Cleanup(func() { g.Expect(source.Destroy(ctx)).To(gomega.Succeed()) })
					checkExtendEvents(t, ctx, format, source, writer, relay)
				})
			})
		}
	}
}

func checkExtendEvents(t *testing.T, ctx context.Context, format string, m, peer coherence.NamedCache[string, string], relay *gapRelay) {
	type metadataEvent = coherence.MapEvent[string, string]
	g := gomega.NewWithT(t)
	events := func() (coherence.MapListener[string, string], chan metadataEvent) {
		ch := make(chan metadataEvent, 16)
		return coherence.NewMapListener[string, string]().OnAny(func(e metadataEvent) { ch <- e }), ch
	}
	listen := func(f filters.Filter) chan metadataEvent {
		t.Helper()
		l, ch := events()
		g.Expect(m.AddFilterListener(ctx, l, f)).To(gomega.Succeed())
		t.Cleanup(func() { g.Expect(m.RemoveFilterListener(ctx, l, f)).To(gomega.Succeed()) })
		return ch
	}
	next := func(ch chan metadataEvent, typ coherence.MapEventType) metadataEvent {
		t.Helper()
		var e metadataEvent
		g.Eventually(ch, 5*time.Second).Should(gomega.Receive(&e))
		g.Expect(e.Type()).To(gomega.Equal(typ))
		return e
	}
	put := func(n string) {
		t.Helper()
		_, err := peer.Put(ctx, "key", n)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	put("aa")
	change := filters.ValueChange(extractors.Extract[int32]("length()"))
	changed := listen(change)
	sibling, shared := events()
	g.Expect(m.AddFilterListener(ctx, sibling, change)).To(gomega.Succeed())
	natural := listen(filters.CacheEvent(filters.MaskDeleted, nil, filters.Natural))
	synthetic := listen(filters.CacheEvent(filters.MaskDeleted, nil, filters.Synthetic))
	key, keyEvents := events()
	g.Expect(m.AddKeyListener(ctx, key, "key")).To(gomega.Succeed())
	defer func() { g.Expect(m.RemoveKeyListener(ctx, key, "key")).To(gomega.Succeed()) }()
	semi := filters.SemiLite(filters.MaskUpdated, nil)
	var transformed chan metadataEvent
	if format == "pof" {
		transformed = listen(semi)
	} else {
		l, _ := events()
		g.Expect(m.AddFilterListener(ctx, l, semi)).To(gomega.HaveOccurred())
	}
	// Both writes change the stored string, but only the second
	// changes the length and should reach the ValueChange subscribers.
	old := "aa"
	for _, n := range []string{"bb", "ccc"} {
		put(n)
		e := next(keyEvents, coherence.EntryUpdated)
		g.Expect(e.NewValue()).To(gomega.HaveValue(gomega.Equal(n)))
		g.Expect(e.OldValue()).To(gomega.HaveValue(gomega.Equal(old)))
		old = n
		if transformed != nil {
			e = next(transformed, coherence.EntryUpdated)
			g.Expect(e.NewValue()).To(gomega.HaveValue(gomega.Equal(n)))
			g.Expect(e.OldValue()).To(gomega.BeNil())
		}
	}
	g.Expect(next(changed, coherence.EntryUpdated).NewValue()).To(gomega.HaveValue(gomega.Equal("ccc")))
	g.Expect(next(shared, coherence.EntryUpdated).NewValue()).To(gomega.HaveValue(gomega.Equal("ccc")))
	g.Expect(m.RemoveFilterListener(ctx, sibling, change)).To(gomega.Succeed())
	before := relay.opened.Load()
	relay.generation.Add(1)
	put("dddd")
	g.Eventually(relay.opened.Load, 6*time.Second).Should(gomega.BeNumerically(">", before))
	barrier := coherence.NewMapListener[string, string]()
	g.Eventually(func() error { return m.AddKeyListener(ctx, barrier, "marker") }, 6*time.Second).Should(gomega.Succeed())
	g.Expect(m.RemoveKeyListener(ctx, barrier, "marker")).To(gomega.Succeed())
	put("eeeee")
	g.Expect(next(changed, coherence.EntryUpdated).NewValue()).To(gomega.HaveValue(gomega.Equal("eeeee")))
	g.Expect(next(keyEvents, coherence.EntryUpdated).OldValue()).To(gomega.HaveValue(gomega.Equal("dddd")))
	if transformed != nil {
		e := next(transformed, coherence.EntryUpdated)
		g.Expect(e.OldValue()).To(gomega.BeNil())
		g.Expect(e.NewValue()).To(gomega.HaveValue(gomega.Equal("eeeee")))
	}
	g.Expect(shared).NotTo(gomega.Receive())
	_, err := peer.Remove(ctx, "key")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next(natural, coherence.EntryDeleted).IsSynthetic()).To(gomega.BeFalse())
	_, err = peer.PutWithExpiry(ctx, "key", "ttl", time.Second)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(next(synthetic, coherence.EntryDeleted).IsSynthetic()).To(gomega.BeTrue())
}
