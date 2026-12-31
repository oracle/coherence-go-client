/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
	"testing"
)

type nullJSONStep struct{ p.Processor }

func (nullJSONStep) MarshalJSON() ([]byte, error) { return []byte("null"), nil }

func TestLiveJSONControls(t *testing.T) {
	runAggregationCases(t, "json-controls", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		_, err := m.Put(ctx, "a", int32(7))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		bad := p.ConditionalPut(f.Always(), int32(42)).AndThen(nullJSONStep{p.Nop()})
		_, err = c.Invoke[string, any, any](ctx, m, "a", bad)
		g.Expect(err).To(gomega.HaveOccurred())
		g.Expect(m.Get(ctx, "a")).To(gomega.HaveValue(gomega.BeNumerically("==", 7)))
		_, err = c.Invoke[string, any, any](ctx, m, "a", p.Priority(0, 0, 0, p.ConditionalPut(f.Always(), int32(0))))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(m.Get(ctx, "a")).To(gomega.HaveValue(gomega.BeNumerically("==", 0)))
		g.Expect(c.AggregateFilter(ctx, m, f.Not(f.Never()), a.Count())).To(gomega.HaveValue(gomega.Equal(int64(1))))
	})
}
