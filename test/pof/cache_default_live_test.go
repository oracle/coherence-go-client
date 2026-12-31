/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
)

func TestLiveDefaultExpiry(t *testing.T) {
	runAggregationCases(t, "ttl", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		s, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer s.Close()
		checkNegotiated(t, s, format)
		acquire := func(opts ...func(*c.CacheOptions)) (c.NamedCache[string, int32], error) {
			return c.GetNamedCache[string, int32](s, m.Name(), opts...)
		}
		check := func(key string, expiring bool) {
			t.Helper()
			g.Expect(m.ContainsKey(ctx, key)).To(gomega.BeTrue())
			fmt.Println("PEER lifetime", m.Name(), key)
			var expiry int64
			if _, err := fmt.Fscanln(os.Stdin, &expiry); err != nil {
				t.Fatal(err)
			}
			if expiring {
				g.Expect(expiry).To(gomega.BeNumerically(">", 0))
			} else {
				g.Expect(expiry).To(gomega.BeZero())
			}
		}
		// Older services can retain an earlier timer when overwriting the same
		// key. Observe each default and explicit override on a fresh mapping.
		for i, ttl := range []time.Duration{time.Minute, 0, c.ExpiryNever} {
			key, override := fmt.Sprintf("default%d", i), fmt.Sprintf("override%d", i)
			cache, err := acquire(c.WithExpiry(ttl))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(acquire()).To(gomega.BeIdenticalTo(cache))
			g.Expect(acquire(c.WithExpiry(ttl))).To(gomega.BeIdenticalTo(cache))
			for _, other := range []time.Duration{0, time.Minute, c.ExpiryNever} {
				if other != ttl {
					_, err = acquire(c.WithExpiry(other))
					g.Expect(err).To(gomega.HaveOccurred())
				}
			}
			_, err = cache.Put(ctx, key, 7)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			check(key, ttl > 0)
			_, err = cache.PutWithExpiry(ctx, override, 31, 0)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			check(override, false)
			cache.Release()
		}
	})
}
