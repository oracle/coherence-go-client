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
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveNestedProperties(t *testing.T) {
	runAggregationCases(t, "nested-writes", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		peer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer peer.Close()
		checkNegotiated(t, peer, format)
		reader, err := c.GetNamedMap[string, any](peer, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		const path = "child.n"
		var doc any = map[string]any{"child": map[string]int{"n": 2}, path: 8}
		if format == "pof" {
			doc = pof.Map{{Key: "child", Value: pof.Map{{Key: "n", Value: int32(2)}}}, {Key: path, Value: int32(8)}}
		}
		_, err = m.Put(ctx, "k", doc)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		check := func(n, literal int32) {
			t.Helper()
			g.Expect(c.Invoke[string, any, int32](ctx, reader, "k", p.ExtractWith(e.Extract[int32](path)))).To(gomega.HaveValue(gomega.Equal(n)))
			g.Expect(c.Invoke[string, any, int32](ctx, reader, "k", p.ExtractWith(e.Universal[int32](path)))).To(gomega.HaveValue(gomega.Equal(literal)))
		}
		check(2, 8)
		for _, step := range []struct {
			proc              p.Processor
			reply, n, literal int32
		}{
			{p.Increment(path, int32(1)), 3, 3, 8},
			{p.Multiply(path, int32(2), true), 3, 6, 8},
			{p.MultiplyLiteral(path, int32(3)), 24, 6, 24},
			{p.IncrementLiteral(path, int32(-1), true), 24, 6, 23},
		} {
			g.Expect(c.Invoke[string, any, int32](ctx, m, "k", step.proc)).To(gomega.HaveValue(gomega.Equal(step.reply)))
			check(step.n, step.literal)
		}
		g.Expect(c.Invoke[string, any, bool](ctx, m, "k", p.Update(path, int32(0)))).To(gomega.HaveValue(gomega.BeTrue()))
		check(0, 23)
		g.Expect(c.Invoke[string, any, bool](ctx, m, "k", p.UpdateLiteral(path, int32(7)))).To(gomega.HaveValue(gomega.BeTrue()))
		check(0, 7)
	})
}
