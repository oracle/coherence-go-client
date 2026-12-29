/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"os"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLiveNearPresent(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the isolated storage and proxy fixture")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				livePresent(t, address, format, store, "map", coherence.ListenPresent)
				livePresent(t, address, format, store, "cache", coherence.ListenAuto)
			})
		}
	}
}

func livePresent(t *testing.T, address, format, store, kind string, strategy coherence.InvalidationStrategyType) {
	ctx, relay, _, m, peer := nearSessions[int32](t, address, store, kind, format, strategy)
	g := gomega.NewWithT(t)
	opt := coherence.NearCacheOptions{HighUnits: 2, InvalidationStrategy: strategy}
	r, err := coherence.NewNearReader(ctx, m, opt)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer r.Close()
	var raw *coherence.NearReader[string, pof.RawValue]
	if format == "pof" {
		raw, err = coherence.NewEncodedNearReader(ctx, m, opt)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer raw.Close()
	}
	put := func(key string, n int32) {
		_, err := peer.Put(ctx, key, n)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	put("a", 1)
	put("b", 2)
	keys := []string{"a", "b", "missing"}
	rows := make(map[string]int32)
	for row := range m.GetAll(ctx, keys) {
		g.Expect(row.Err).NotTo(gomega.HaveOccurred())
		rows[row.Key] = row.Value
	}
	g.Expect(rows).To(gomega.Equal(map[string]int32{"a": 1, "b": 2}))
	g.Expect(r.GetAll(ctx, keys)).To(gomega.HaveLen(2))
	if raw != nil {
		g.Expect(raw.GetAll(ctx, keys)).To(gomega.HaveLen(2))
	}
	stats := m.GetNearCacheStats()
	for range 4 {
		put("outside", 0)
	}
	put("a", 3)
	// No all-entry listener or unrelated public event can invalidate this row.
	g.Eventually(stats.Size, 5*time.Second).Should(gomega.Equal(1))
	g.Eventually(r.Stats().Size, 5*time.Second).Should(gomega.Equal(1))
	if raw != nil {
		g.Eventually(raw.Stats().Size, 5*time.Second).Should(gomega.Equal(1))
		raw.Close()
	}
	g.Expect(m.Get(ctx, "b")).To(gomega.HaveValue(gomega.Equal(int32(2))))
	g.Expect(stats.GetCacheHits()).To(gomega.Equal(int64(1)))
	g.Expect(m.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(3))))
	g.Expect(r.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(3))))
	r.Close()
	// Drop a real key event and the stream. Cached hits must be withdrawn
	// and a later read must acquire a usable subscription again.
	relay.generation.Add(1)
	put("a", 4)
	g.Eventually(stats.Size, 5*time.Second).Should(gomega.BeZero())
	probe := coherence.NewMapListener[string, int32]()
	g.Eventually(func() error { return m.AddKeyListenerLite(ctx, probe, "ready") }, 8*time.Second).Should(gomega.Succeed())
	g.Expect(m.RemoveKeyListener(ctx, probe, "ready")).To(gomega.Succeed())
	g.Expect(m.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(4))))
	g.Expect(stats.Size()).To(gomega.Equal(1))
	put("a", 5)
	g.Eventually(stats.Size, 5*time.Second).Should(gomega.BeZero())
	g.Expect(m.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(5))))
	g.Expect(peer.Truncate(ctx)).To(gomega.Succeed())
	g.Eventually(stats.Size, 5*time.Second).Should(gomega.BeZero())
	g.Expect(peer.Destroy(ctx)).To(gomega.Succeed())
}
