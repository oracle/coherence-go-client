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
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveProcessorBranches(t *testing.T) {
	runAggregationCases(t, "branches", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		peer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer peer.Close()
		checkNegotiated(t, peer, format)
		observer, err := c.GetNamedMap[string, int32](peer, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		verify := func(p processors.Processor, steps int, stored int32) {
			t.Helper()
			_, err := observer.Put(ctx, "a", 7)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			rows, err := c.Invoke[string, any, any](ctx, m, "a", p)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(rows).To(gomega.HaveValue(gomega.HaveLen(steps)))
			g.Expect(observer.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(stored)))
		}
		original := processors.Nop().AndThen(processors.Nop())
		wrapped := original.When(filters.Always())
		left := original.AndThen(processors.ConditionalPut(filters.Always(), int32(99)))
		right := original.AndThen(processors.ConditionalPut(filters.Always(), int32(42)))
		verify(original, 2, 7)
		verify(wrapped, 2, 7)
		verify(left, 3, 99)
		verify(right.When(filters.Always()), 3, 42)
		verify(original, 2, 7)
	})
}
