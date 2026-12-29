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
)

func TestLiveExtractedViews(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires split storage and proxy")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				g := gomega.NewWithT(t)
				ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
				defer cancel()
				local, relay := startGapRelay(t, address, nil)
				name := store + "-extracted-" + uuid.NewString()
				open := func(addr, format string) coherence.NamedCache[string, any] {
					// No Account binding on the POF reader. Decoding a source
					// value instead of a projected property would fail.
					s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat(format))
					g.Expect(err).NotTo(gomega.HaveOccurred())
					t.Cleanup(s.Close)
					checkNegotiated(t, s, format)
					m, err := coherence.GetNamedCache[string, any](s, name)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					return m
				}
				source, peer := open(local, format), open(address, "json")
				defer func() { g.Expect(peer.Destroy(ctx)).To(gomega.Succeed()) }()
				const base int64 = 1 << 32
				put := func(k string, owner any, n int64) {
					t.Helper()
					_, err := peer.Put(ctx, k, map[string]any{"@class": "account", "owner": owner, "balance": base + n, "currency": "EUR"})
					g.Expect(err).NotTo(gomega.HaveOccurred())
				}
				put("a", "Ada", 1)
				put("b", "Bob", -1)
				put("n", nil, 2)
				relay.sourceReady.Store(true)
				f := filters.Greater(extractors.Extract[int64]("balance"), base)
				view, err := coherence.NewExtractedQueryCache(ctx, source, f, extractors.Extract[string]("owner"), coherence.WithViewVerification(500*time.Millisecond))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer view.Close()
				expect := func(k, want string, found bool) {
					t.Helper()
					g.Eventually(func() bool {
						v, exists, err := view.Get(k)
						return err == nil && exists == found && ((v == nil && want == "") || (v != nil && *v == want))
					}, 8*time.Second).Should(gomega.BeTrue())
				}
				expect("a", "Ada", true)
				expect("n", "", true)
				expect("b", "", false)
				first := view.Status().Generation
				put("a", "Anna", 2)
				expect("a", "Anna", true)
				put("n", "Eve", 3)
				expect("n", "Eve", true)
				put("b", "Bea", 2)
				expect("b", "Bea", true)
				put("a", "Anna", -1)
				expect("a", "", false)
				put("n", nil, 4)
				expect("n", "", true)
				g.Expect(view.Status().Generation).To(gomega.Equal(first))
				relay.interrupt.Store(true)
				put("b", "Zoe", 3)
				expect("b", "Zoe", true)
				g.Expect(view.Status().Generation).To(gomega.BeNumerically(">", first))
				expect("n", "", true)
				_, err = peer.Remove(ctx, "b")
				g.Expect(err).NotTo(gomega.HaveOccurred())
				expect("b", "", false)
			})
		}
	}
}
