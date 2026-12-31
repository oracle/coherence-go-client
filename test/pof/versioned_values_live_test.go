/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveVersionedValues(t *testing.T) {
	runAggregationCases(t, "versioned-values", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		g.Expect(m.PutAll(ctx, map[string]any{"a": int32(7), "b": int32(31)})).To(gomega.Succeed())
		peer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer peer.Close()
		checkNegotiated(t, peer, format)
		reader, err := c.GetNamedMap[string, int32](peer, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		for _, proposal := range []any{nil, (*processorItem)(nil), json.RawMessage("null")} {
			for _, op := range []p.Processor{
				p.VersionedPut(proposal, true, false),
				p.VersionedPutAll(map[string]any{"b": nil, "a": proposal}, false, true),
			} {
				// A bad second step must prevent the first step from running.
				chain := p.ConditionalPut(filters.Always(), int32(42)).AndThen(op)
				_, err = c.Invoke[string, any, any](ctx, m, "a", chain)
				g.Expect(err).To(gomega.HaveOccurred())
				g.Expect(c.InvokeAllKeysBlind(ctx, m, []string{"a", "b"}, chain)).To(gomega.HaveOccurred())
				g.Expect(reader.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(7))))
				g.Expect(reader.Get(ctx, "b")).To(gomega.HaveValue(gomega.Equal(int32(31))))
			}
		}
		g.Expect(c.Invoke[string, any, bool](ctx, m, "a", p.Nop())).To(gomega.HaveValue(gomega.BeTrue()))
		g.Expect(c.Invoke[string, any, any](ctx, m, "b", p.ConditionalPut[any](filters.Always(), nil))).To(gomega.BeNil())
		stored, present, err := reader.Lookup(ctx, "b")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(present).To(gomega.BeTrue())
		g.Expect(stored).To(gomega.BeNil())
	})
}
