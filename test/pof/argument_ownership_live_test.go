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

func TestLiveArgumentOwnership(t *testing.T) {
	runAggregationCases(t, "arguments", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		peer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer peer.Close()
		checkNegotiated(t, peer, format)
		reader, err := c.GetNamedMap[string, int32](peer, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		id := extractors.Identity[int32]()
		parts := []filters.Filter{filters.Equal(id, int32(7)), filters.Always()}
		all := filters.All(parts...)
		parts[1] = filters.Never()
		anyOf := filters.Any(parts...)
		values := []int32{7}
		in := filters.In(id, values)
		parts[0], parts[1], values[0] = filters.Always(), filters.Always(), 31
		for _, predicate := range []filters.Filter{all, anyOf, in} {
			_, err = reader.Put(ctx, "a", 7)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			_, err = reader.Put(ctx, "b", 31)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(c.InvokeAllFilterBlind(ctx, m, predicate, processors.ConditionalPut(filters.Always(), int32(99)))).To(gomega.Succeed())
			g.Expect(reader.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(99))))
			g.Expect(reader.Get(ctx, "b")).To(gomega.HaveValue(gomega.Equal(int32(31))))
		}
	})
}
