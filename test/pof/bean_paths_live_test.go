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

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveBeanPaths(t *testing.T) {
	if os.Getenv("GO_POF_TEST_PEER") != "1" {
		t.Skip("requires the Java storage peer")
	}
	runAggregationCases(t, "bean", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, store string) {
		g := gomega.NewWithT(t)
		check := func(op string, want [3]int32) {
			t.Helper()
			fmt.Println("PEER bean", m.Name(), op)
			var got [3]int32
			if _, err := fmt.Fscanln(os.Stdin, &got[0], &got[1], &got[2]); err != nil {
				t.Fatal(err)
			}
			g.Expect(got).To(gomega.Equal(want))
		}
		check("seed", [3]int32{4, 2, 3})
		if store == "java" {
			path := p.PropertyManipulator{Name: "Value.Value"}
			g.Expect(c.Invoke[string, any, int32](ctx, m, "a", p.MultiplyWith(path, int32(2), true))).To(gomega.HaveValue(gomega.Equal(int32(3))))
			check("read", [3]int32{4, 2, 6})
			g.Expect(c.Invoke[string, any, int32](ctx, m, "a", p.IncrementWith(path, int32(1)))).To(gomega.HaveValue(gomega.Equal(int32(7))))
			check("read", [3]int32{4, 2, 7})
			return
		}
		child := p.PropertyManipulator{Name: "Child.Score"}
		leaf := p.PropertyManipulator{Name: "Child.Child.Score"}
		prefixed := p.PropertyManipulator{Name: "Child.Child.Score", UseIsPrefix: true}
		for _, step := range []struct {
			op     p.Processor
			reply  int32
			stored [3]int32
		}{
			{p.MultiplyWith(child, int32(3), true), 2, [3]int32{4, 6, 3}},
			{p.IncrementWith(leaf, int32(2)), 5, [3]int32{4, 6, 5}},
			{p.IncrementWith(prefixed, int32(1), true), 15, [3]int32{4, 6, 16}},
			{p.MultiplyWith(child, int32(0)), 0, [3]int32{4, 0, 16}},
			{p.IncrementWith(p.PropertyManipulator{Name: "Score"}, int32(1)), 5, [3]int32{5, 0, 16}},
		} {
			g.Expect(c.Invoke[string, any, int32](ctx, m, "a", step.op)).To(gomega.HaveValue(gomega.Equal(step.reply)))
			check("read", step.stored)
		}
		_, err := c.Invoke[string, any, int32](ctx, m, "a", p.IncrementWith(p.PropertyManipulator{Name: "Child..Score"}, int32(42)))
		g.Expect(err).To(gomega.HaveOccurred())
		check("read", [3]int32{5, 0, 16})
	})
}
