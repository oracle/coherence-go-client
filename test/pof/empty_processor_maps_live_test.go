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
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveEmptyProcessorMaps(t *testing.T) {
	runAggregationCases(t, "empty-processor-maps", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		peer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer peer.Close()
		checkNegotiated(t, peer, format)
		other, err := c.GetNamedMap[string, int32](peer, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(other.PutAll(ctx, map[string]int32{"a": 7, "b": 31})).To(gomega.Succeed())
		for _, proc := range []p.Processor{
			p.ConditionalPutAll(filters.Always(), map[string]int32{}),
			p.ConditionalPutAll(filters.Never(), map[string]int32(nil)),
			p.VersionedPutAll(map[string]any{}, true, true),
			p.VersionedPutAll(map[string]any(nil), false, false),
		} {
			g.Expect(c.Invoke[string, any, any](ctx, m, "a", proc)).To(gomega.BeNil())
			g.Expect(c.InvokeAllKeysBlind(ctx, m, []string{"a", "b", "missing"}, proc)).To(gomega.Succeed())
			g.Expect(other.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(7))))
			g.Expect(other.Get(ctx, "b")).To(gomega.HaveValue(gomega.Equal(int32(31))))
			g.Expect(other.ContainsKey(ctx, "missing")).To(gomega.BeFalse())
			// The outer selection still has a target. Execute the next step on it.
			chain := proc.AndThen(p.ConditionalPutAll(filters.Always(), map[string]int32{"a": 42}))
			g.Expect(c.Invoke[string, any, any](ctx, m, "a", chain)).To(gomega.HaveValue(gomega.HaveExactElements(gomega.BeNil(), gomega.BeNil())))
			g.Expect(other.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(42))))
			_, err = other.Put(ctx, "a", 7)
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
	})
}
