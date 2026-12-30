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

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveScopedMutations(t *testing.T) {
	runAggregationCases(t, "scoped-writes", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		other, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer other.Close()
		peer, err := c.GetNamedMap[string, int32](other, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(peer.PutAll(ctx, map[string]int32{"a": 7, "b": 42, "outside": 3})).To(gomega.Succeed())
		check := func(key string, v int32) {
			t.Helper()
			g.Expect(peer.Get(ctx, key)).To(gomega.HaveValue(gomega.Equal(v)))
		}
		allowed := []string{"a", "new"}
		w, err := c.NewWritableQueryCache(ctx, m, filters.In(extractors.Key[string](), allowed))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer w.Close()
		allowed[0] = "outside"
		g.Expect(w.PutAll(ctx, nil)).To(gomega.BeEmpty())
		_, err = w.PutAll(ctx, []c.Entry[string, any]{{Key: "a", Value: int32(9)}, {Key: "a", Value: int32(13)}})
		g.Expect(err).To(gomega.HaveOccurred())
		check("a", 7)
		g.Expect(w.PutAll(ctx, []c.Entry[string, any]{{Key: "a", Value: int32(8)}, {Key: "outside", Value: int32(9)}, {Key: "new", Value: int32(10)}})).To(gomega.Equal([]bool{true, false, true}))
		check("a", 8)
		check("outside", 3)
		check("new", 10)

		id := extractors.Identity[int32]()
		u, err := c.NewUpdatingQueryCache(ctx, m, filters.Greater(id, int32(5)))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer u.Close()
		// The peer withdraws an entry after the initial image. The server's
		// current value, independent of local listener timing, governs admission.
		_, err = peer.Put(ctx, "a", 2)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(u.PutAll(ctx, []c.Entry[string, any]{{Key: "a", Value: int32(99)}, {Key: "b", Value: int32(1)}, {Key: "missing", Value: int32(15)}})).To(gomega.Equal([]bool{false, true, false}))
		g.Expect(peer.ContainsKey(ctx, "missing")).To(gomega.BeFalse())
		check("a", 2)
		check("b", 1)
		_, err = peer.Put(ctx, "another", 11)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		put := processors.ConditionalPut(filters.Always(), int32(12))
		_, err = c.InvokeViewFilter[string, any, any](ctx, u, filters.Less(id, int32(11)), put)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		check("new", 12)
		check("another", 11)
		check("outside", 3)
		g.Expect(u.Clear(ctx)).To(gomega.Succeed())
		g.Expect(peer.ContainsKey(ctx, "new")).To(gomega.BeFalse())
		g.Expect(peer.ContainsKey(ctx, "another")).To(gomega.BeFalse())
		check("a", 2)
		check("b", 1)
		check("outside", 3)
		g.Expect(w.Clear(ctx)).To(gomega.Succeed())
		g.Expect(peer.ContainsKey(ctx, "a")).To(gomega.BeFalse())
		check("b", 1)
		check("outside", 3)
	})
}
