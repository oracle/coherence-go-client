/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"iter"
	"os"
	"testing"
	"time"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveViewReplacement(t *testing.T) {
	runAggregationCases(t, "view-mode", func(t *testing.T, ctx context.Context, _ *c.Session, peer c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		address, relay := startGapRelay(t, os.Getenv("GO_POF_TEST_ADDRESS"), nil)
		s, err := c.NewSession(ctx, c.WithAddress(address), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer s.Close()
		m, err := c.GetNamedMap[string, int32](s, peer.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		put := func(key string, value any) {
			t.Helper()
			_, err := peer.Put(ctx, key, value)
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		put("a", int32(7))
		put("n", nil)
		put("b", int32(3))
		relay.sourceReady.Store(true)
		ids := []string{"a", "n"}
		match := filters.In(extractors.Key[string](), ids)
		set, err := c.NewContinuousKeySet(ctx, m, match)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer set.Close()
		ids[0] = "b"
		original := set.Status().Generation
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = set.ToValues(cancelled)
		g.Expect(err).To(gomega.MatchError(context.Canceled))
		g.Expect(set.Size()).To(gomega.Equal(2))
		full, err := set.ToValues(ctx)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer full.Close()
		g.Expect(full.Status().Generation).To(gomega.BeNumerically(">", original))
		g.Expect(set.Status().State).To(gomega.Equal(c.ViewClosed))
		g.Expect(full.ContainsKey("b")).To(gomega.BeFalse())
		null, ok, err := full.Lookup("n")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(ok).To(gomega.BeTrue())
		g.Expect(null).To(gomega.BeNil())
		v, found, err := full.Lookup("a")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(found).To(gomega.BeTrue())
		g.Expect(v).To(gomega.HaveValue(gomega.Equal(int32(7))))
		index, err := full.Index(1024)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer index.Close()
		g.Expect(index.Keys(nil)).To(gomega.Equal([]string{"n"}))
		next, stop := iter.Pull2(full.Changes(ctx, 8, 1024))
		defer stop()
		event, err, ok := next()
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(ok).To(gomega.BeTrue())
		g.Expect(event.Kind).To(gomega.Equal(c.ViewInsert))
		keys, err := full.ToKeys(ctx)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer keys.Close()
		g.Expect(keys.Status().Generation).To(gomega.BeNumerically(">", event.Generation))
		g.Expect(full.Status().State).To(gomega.Equal(c.ViewClosed))
		_, err = index.Keys(nil)
		g.Expect(errors.Is(err, c.ErrViewClosed)).To(gomega.BeTrue())
		_, err, ok = next()
		g.Expect(ok).To(gomega.BeTrue())
		g.Expect(errors.Is(err, c.ErrViewClosed)).To(gomega.BeTrue())
		stop()
		// Interrupt the only active view listener, recover, then change mode again.
		before := keys.Status().Generation
		relay.interrupt.Store(true)
		_, err = peer.Remove(ctx, "a")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Eventually(func() bool { return keys.Status().Generation > before && keys.Status().State == c.ViewReady }, 8*time.Second).Should(gomega.BeTrue())
		g.Expect(keys.Size()).To(gomega.Equal(1))
		put("a", int32(18))
		restored, err := keys.ToValues(ctx)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer restored.Close()
		value, present, err := restored.Lookup("a")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(present).To(gomega.BeTrue())
		g.Expect(value).To(gomega.HaveValue(gomega.Equal(int32(18))))
		// This limit fits the serialized key alone. A failed expansion must
		// leave both the original key set and the full sibling subscribed.
		limited, err := c.NewContinuousKeySet(ctx, m, filters.Equal(extractors.Key[string](), "a"), c.WithViewCapacity(1, 4))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer limited.Close()
		_, err = limited.ToValues(ctx)
		g.Expect(errors.Is(err, c.ErrViewCapacity)).To(gomega.BeTrue())
		g.Expect(limited.ContainsKey("a")).To(gomega.BeTrue())
		g.Expect(peer.Truncate(ctx)).To(gomega.Succeed())
		g.Eventually(limited.Size, 8*time.Second).Should(gomega.Equal(0))
		g.Eventually(restored.Size, 8*time.Second).Should(gomega.Equal(0))
		put("a", int32(25))
		g.Eventually(limited.Size, 8*time.Second).Should(gomega.Equal(1))
		g.Eventually(restored.Size, 8*time.Second).Should(gomega.Equal(1))
	})
}
