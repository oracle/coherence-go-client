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
)

// The public type is deliberately opaque to typed selector inspection. Its
// final wire class and key tokens must determine query reply membership.
type encodedQueryFilter struct {
	f.Filter
	raw   string
	calls int
}

func (f *encodedQueryFilter) MarshalJSON() ([]byte, error) {
	f.calls++
	return []byte(f.raw), nil
}

func TestLiveQueryMembership(t *testing.T) {
	runAggregationCases(t, "query-membership", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		for _, k := range []string{"alpha", "b", "outside", "n"} {
			var value any = int32(7)
			if k == "n" {
				value = nil
			}
			_, err := m.Put(ctx, k, value)
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		checkLiveQueryMembership(t, ctx, m, f.InKeySet(f.Always(), "alpha", "b", "missing", "n"), f.InKeySet[string](nil))
		if format == "json" {
			const prefix = `{"@class":"util.filter.InKeySetFilter","filter":{"@class":"util.filter.AlwaysFilter"},"keys":`
			scope := &encodedQueryFilter{raw: prefix + `["\u0061lpha","b","missing","n"]}`}
			empty := &encodedQueryFilter{raw: prefix + `[]}`}
			checkLiveQueryMembership(t, ctx, m, scope, empty)
			g.Expect(scope.calls).To(gomega.Equal(3), "each query must encode the custom selector once")
			g.Expect(empty.calls).To(gomega.Equal(3), "each empty selection must validate its final encoding once")
		}
		g.Expect(m.Size(ctx)).To(gomega.Equal(4))
		g.Expect(m.ContainsKey(ctx, "missing")).To(gomega.BeFalse())
		g.Expect(m.ContainsKey(ctx, "n")).To(gomega.BeTrue())
		g.Expect(m.Get(ctx, "outside")).To(gomega.HaveValue(gomega.BeNumerically("==", 7)))
	})
}

func checkLiveQueryMembership(t *testing.T, ctx context.Context, m c.NamedMap[string, any], scope, empty f.Filter) {
	t.Helper()
	g := gomega.NewWithT(t)
	var keys []string
	for key, err := range c.StreamKeys(ctx, m, scope) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		keys = append(keys, key)
	}
	g.Expect(keys).To(gomega.ConsistOf("alpha", "b", "n"))
	var entries []string
	for row, err := range c.StreamEntries(ctx, m, scope) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		entries = append(entries, row.Key)
		if row.Key == "n" {
			g.Expect(row.Value).To(gomega.BeNil())
		} else {
			g.Expect(row.Value).To(gomega.HaveValue(gomega.BeNumerically("==", 7)))
		}
	}
	g.Expect(entries).To(gomega.ConsistOf(keys))
	var count, nulls int
	for v, err := range c.StreamValues(ctx, m, scope) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		if v == nil {
			nulls++
		} else {
			g.Expect(*v).To(gomega.BeNumerically("==", 7))
		}
		count++
	}
	g.Expect(count).To(gomega.Equal(3))
	g.Expect(nulls).To(gomega.Equal(1))
	for row, err := range c.StreamEntries(ctx, m, empty) {
		t.Fatalf("unexpected empty selection entry %v, error %v", row, err)
	}
	for key, err := range c.StreamKeys(ctx, m, empty) {
		t.Fatalf("unexpected empty selection key %v, error %v", key, err)
	}
	for value, err := range c.StreamValues(ctx, m, empty) {
		t.Fatalf("unexpected empty selection value %v, error %v", value, err)
	}
}
