/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
)

func TestLiveContinuousAggregation(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires split storage and proxy")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"pof", "java"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				g := gomega.NewWithT(t)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer s.Close()
				checkNegotiated(t, s, format)
				m, err := coherence.GetNamedMap[string, int32](s, store+"-continuous-"+uuid.NewString())
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer func() { g.Expect(m.Destroy(ctx)).To(gomega.Succeed()) }()
				put := func(k string, v int32) {
					t.Helper()
					_, err := m.Put(ctx, k, v)
					g.Expect(err).NotTo(gomega.HaveOccurred())
				}
				put("a", 12)
				put("b", 5)
				count, err := coherence.NewContinuousAggregation(m, aboveTen(), aggregators.Count())
				if s.GetProtocolVersion() == 0 {
					g.Expect(errors.Is(err, coherence.ErrContinuousAggregationUnsupported)).To(gomega.BeTrue())
					g.Expect(m.Size(ctx)).To(gomega.Equal(2))
					return
				}
				g.Expect(err).NotTo(gomega.HaveOccurred())
				err = count.Register(ctx)
				if os.Getenv("GO_CONTINUOUS") != "1" {
					g.Expect(err).To(gomega.MatchError(coherence.ErrContinuousAggregationUnsupported))
					g.Expect(m.Size(ctx)).To(gomega.Equal(2))
					return
				}
				g.Expect(err).NotTo(gomega.HaveOccurred())
				maximum, err := coherence.NewContinuousAggregation(m, aboveTen(), aggregators.Max(extractors.Identity[int32]()))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(maximum.Register(ctx)).To(gomega.Succeed())
				verify := func(n int64, high int32) {
					t.Helper()
					ordinary, err := coherence.AggregateFilter(ctx, m, aboveTen(), aggregators.Count())
					g.Expect(err).NotTo(gomega.HaveOccurred())
					g.Expect(ordinary).To(gomega.HaveValue(gomega.Equal(n)))
					g.Expect(count.Query(ctx)).To(gomega.Equal(ordinary))
					g.Expect(maximum.Query(ctx)).To(gomega.HaveValue(gomega.Equal(high)))
					g.Expect(s.GetProtocolVersion()).To(gomega.Equal(int32(1)))
				}
				verify(1, 12)
				put("b", 19)
				verify(2, 19)
				put("b", 1)
				verify(1, 12)
				g.Expect(count.Remove(ctx)).To(gomega.Succeed())
				_, err = count.Query(ctx)
				g.Expect(err).To(gomega.HaveOccurred())
				g.Expect(maximum.Query(ctx)).To(gomega.HaveValue(gomega.Equal(int32(12))))
				g.Expect(maximum.Remove(ctx)).To(gomega.Succeed())
				id := extractors.Identity[int32]()
				compareContinuous(t, ctx, m, aggregators.Min(id))
				compareContinuous(t, ctx, m, aggregators.Sum(id))
				compareContinuous(t, ctx, m, aggregators.Average(id))
				compareContinuous(t, ctx, m, aggregators.Distinct(id))
				g.Expect(m.Size(ctx)).To(gomega.Equal(2))
			})
		}
	}
}

func compareContinuous[R any](t *testing.T, ctx context.Context, m coherence.NamedMap[string, int32], a aggregators.Aggregator[R]) {
	t.Helper()
	g := gomega.NewWithT(t)
	def, err := coherence.NewContinuousAggregation(m, aboveTen(), a)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(def.Register(ctx)).To(gomega.Succeed())
	ordinary, err := coherence.AggregateFilter(ctx, m, aboveTen(), a)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(ordinary).NotTo(gomega.BeNil())
	g.Expect(def.Query(ctx)).To(gomega.Equal(ordinary))
	g.Expect(def.Remove(ctx)).To(gomega.Succeed())
}
