/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

type encodedWrite struct {
	p.Processor
	raw string
}

func (w encodedWrite) MarshalJSON() ([]byte, error) { return []byte(w.raw), nil }

func TestLiveEncodedWrites(t *testing.T) {
	runAggregationCases(t, "encoded-writes", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		_, err := m.Put(ctx, "a", int32(7))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		for _, raw := range []string{
			`{"@class":"processor.VersionedPut","value":null}`,
			`{"@class":"processor.VersionedPutAll","entries":{"entries":[{"key":"a"}]}}`,
			`{"@class":"processor.ConditionalPutAll","filter":{"@class":"util.filter.AlwaysFilter"},"entries":{"entries":[{"key":"a","value":1},{"key":"a","value":42}]}}`,
		} {
			op := p.ConditionalPut(f.Always(), int32(42)).AndThen(encodedWrite{p.Nop(), raw})
			_, err = c.Invoke[string, any, any](ctx, m, "a", op)
			g.Expect(err).To(gomega.HaveOccurred())
			g.Expect(c.InvokeAllKeysBlind(ctx, m, []string{"a"}, op)).To(gomega.HaveOccurred())
			g.Expect(m.Get(ctx, "a")).To(gomega.HaveValue(gomega.BeNumerically("==", 7)))
		}
		valid := p.ConditionalPutAll(f.Always(), map[string]int32{"a": 0})
		g.Expect(c.InvokeAllKeysBlind(ctx, m, []string{"a"}, valid)).To(gomega.Succeed())
		g.Expect(m.Get(ctx, "a")).To(gomega.HaveValue(gomega.BeNumerically("==", 0)))
	})
}
