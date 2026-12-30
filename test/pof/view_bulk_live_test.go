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
	"github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveViewBulk(t *testing.T) {
	runAggregationCases(t, "source-bulk", func(t *testing.T, ctx context.Context, _ *coherence.Session, m coherence.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		s, err := coherence.NewSession(ctx, coherence.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), coherence.WithPlainText(), coherence.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer s.Close()
		peer, err := coherence.GetNamedMap[string, int32](s, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(peer.PutAll(ctx, map[string]int32{"a": 3, "b": 7, "outside": 11})).To(gomega.Succeed())
		_, err = m.Put(ctx, "null", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		keys := []string{"a", "b", "null", "missing"}
		predicate := filters.In(extractors.Key[string](), keys)
		members, err := coherence.NewContinuousKeySet(ctx, m, predicate)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer members.Close()
		w, err := coherence.NewWritableQueryCache(ctx, m, predicate)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer w.Close()
		keys[0] = "outside"
		rows, err := members.GetAllFromSource(ctx, []string{"missing", "null", "b", "outside", "b"})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(2))
		g.Expect(rows[0].Key).To(gomega.Equal("null"))
		g.Expect(rows[0].Value).To(gomega.BeNil())
		g.Expect(rows[1].Key).To(gomega.Equal("b"))
		g.Expect(*rows[1].Value).To(gomega.BeNumerically("==", 7))
		g.Expect(coherence.AggregateViewKeys(ctx, members, []string{"missing", "b", "outside", "b"}, a.Count())).To(gomega.HaveValue(gomega.Equal(int64(1))))
		g.Expect(coherence.AggregateViewKeys(ctx, w, []string{}, a.Count())).To(gomega.HaveValue(gomega.Equal(int64(0))))
		g.Expect(coherence.AggregateViewFilter(ctx, w, filters.Greater(extractors.Identity[int32](), 3), a.Count())).To(gomega.HaveValue(gomega.Equal(int64(1))))
		put := processors.ConditionalPut(filters.Always(), int32(19))
		targets := []string{"a", "missing", "outside"}
		_, err = coherence.InvokeViewKeys[string, any, any](ctx, w, targets, put)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(peer.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(19))))
		g.Expect(peer.Get(ctx, "outside")).To(gomega.HaveValue(gomega.Equal(int32(11))))
		g.Expect(peer.ContainsKey(ctx, "missing")).To(gomega.BeFalse())
		_, err = coherence.InvokeViewKeys[string, any, any](ctx, w, []string{"b", "b"}, put)
		g.Expect(err).To(gomega.HaveOccurred())
		_, err = coherence.InvokeViewKeys[string, any, any](ctx, w, nil, put)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(peer.Get(ctx, "b")).To(gomega.HaveValue(gomega.Equal(int32(7))))
	})
}
