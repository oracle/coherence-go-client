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

func TestLiveWritableViews(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires split storage and proxy")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				g := gomega.NewWithT(t)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				name := store + "-write-view-" + uuid.NewString()
				open := func() coherence.NamedCache[string, int32] {
					s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
					g.Expect(err).NotTo(gomega.HaveOccurred())
					t.Cleanup(s.Close)
					checkNegotiated(t, s, format)
					c, err := coherence.GetNamedCache[string, int32](s, name)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					return c
				}
				source, peer := open(), open()
				defer func() { g.Expect(peer.Destroy(ctx)).To(gomega.Succeed()) }()
				_, err := peer.Put(ctx, "outside", 42)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				w, err := coherence.NewWritableQueryCache(ctx, source, filters.Equal(extractors.Key[string](), "inside"))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer w.Close()
				g.Expect(w.Put(ctx, "outside", 17)).To(gomega.BeFalse())
				g.Expect(w.Remove(ctx, "outside")).To(gomega.BeFalse())
				g.Expect(peer.Get(ctx, "outside")).To(gomega.HaveValue(gomega.Equal(int32(42))))
				g.Expect(w.Put(ctx, "inside", 0)).To(gomega.BeTrue())
				g.Expect(peer.Get(ctx, "inside")).To(gomega.HaveValue(gomega.Equal(int32(0))))
				g.Eventually(func() (bool, error) { return w.View().ContainsKey("inside") }, 4*time.Second).Should(gomega.BeTrue())
				g.Expect(w.Put(ctx, "inside", 99)).To(gomega.BeTrue())
				g.Expect(peer.Get(ctx, "inside")).To(gomega.HaveValue(gomega.Equal(int32(99))))
				g.Expect(w.Remove(ctx, "inside")).To(gomega.BeTrue())
				g.Expect(w.Remove(ctx, "inside")).To(gomega.BeFalse())
				g.Expect(peer.ContainsKey(ctx, "inside")).To(gomega.BeFalse())
				g.Eventually(func() (bool, error) { return w.View().ContainsKey("inside") }, 4*time.Second).Should(gomega.BeFalse())
				w.Close()
				_, err = w.Put(ctx, "inside", 1)
				g.Expect(err).To(gomega.MatchError(coherence.ErrViewClosed))
				g.Expect(source.ContainsKey(ctx, "inside")).To(gomega.BeFalse())
			})
		}
	}
}
