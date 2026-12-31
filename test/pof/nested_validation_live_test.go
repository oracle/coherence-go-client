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
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	"google.golang.org/grpc/status"
)

func TestLiveNestedValidation(t *testing.T) {
	runAggregationCases(t, "nested-validation", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		_, err := m.Put(ctx, "a", int32(7))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		for _, proc := range []processors.Processor{
			processors.Nop().AndThen(nil),
			processors.ConditionalPut(nil, int32(99)),
			processors.ConditionalPut(filters.Not(nil), int32(99)),
			processors.Priority(0, 0, 0, processors.Nop().When(nil)),
		} {
			err = c.InvokeAllKeysBlind(ctx, m, []string{"a"}, proc)
			g.Expect(err).To(gomega.HaveOccurred())
			if _, remote := status.FromError(err); remote {
				t.Fatalf("expected client validation, got %v", err)
			}
		}
		g.Expect(c.Invoke[string, any, int32](ctx, m, "a", processors.ConditionalPutReturning(filters.Never(), int32(99)))).To(gomega.HaveValue(gomega.Equal(int32(7))))
		g.Expect(c.Invoke[string, any, any](ctx, m, "a", processors.ConditionalPut[any](filters.Always(), nil))).To(gomega.BeNil())
		g.Expect(m.ContainsKey(ctx, "a")).To(gomega.BeTrue())
		g.Expect(m.Get(ctx, "a")).To(gomega.BeNil())
	})
}
