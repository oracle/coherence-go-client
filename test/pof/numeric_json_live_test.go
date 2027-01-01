/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */
package pof_test

import (
	"context"
	"errors"
	"math"
	"math/big"
	"os"
	"testing"
	"time"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Public factories are tested against the actual alias resource in the test
// classpath. That test-only evidence is not a client version/capability gate.
func TestLiveJSONNumericBoundaries(t *testing.T) {
	runAggregationCases(t, "json-numeric", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		id := e.Identity[float64]()
		if format == "json" && os.Getenv("GO_POF_TEST_JSON_NUMERIC") != "1" {
			_, err := c.Aggregate(ctx, m, a.DoubleAverage(id))
			expectNumericAliasFailure(t, err)
			g.Expect(m.Size(ctx)).To(gomega.Equal(0))
			t.Log("actual core lacks numeric aliases: explicit server rejection and reuse")
			return
		}
		writer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat("pof"), c.WithReadyTimeout(5*time.Second))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer writer.Close()
		peer, err := c.GetNamedMap[string, any](writer, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		conn, err := grpc.NewClient(os.Getenv("GO_POF_TEST_ADDRESS"), grpc.WithTransportCredentials(insecure.NewCredentials()))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer func() { g.Expect(conn.Close()).To(gomega.Succeed()) }()
		observer := v0.NewNamedCacheServiceClient(conn)
		key, err := pof.NewKeySerializer[string](nil).Serialize("k")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		reads, calls := 0, 0
		observe := func(want *float64) []byte {
			t.Helper()
			reply, err := observer.Get(ctx, &v0.GetRequest{Cache: m.Name(), Format: "pof", Key: key})
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(reply.GetPresent()).To(gomega.BeTrue())
			g.Expect(reply.GetValue()).NotTo(gomega.BeEmpty())
			got, err := pof.NewSerializer[float64](nil).Deserialize(reply.GetValue())
			g.Expect(err).NotTo(gomega.HaveOccurred())
			if want == nil {
				g.Expect(got).To(gomega.BeNil())
			} else {
				g.Expect(got).NotTo(gomega.BeNil())
				sameNumericFloat(t, *got, *want)
			}
			reads++
			t.Logf("independent POF read %d: %x", reads, reply.GetValue())
			return reply.GetValue()
		}
		doubles := []a.Aggregator[float64]{a.DoubleMin(id), a.DoubleMax(id), a.DoubleSum(id), a.DoubleAverage(id)}
		longs := []a.Aggregator[int64]{a.LongMin(id), a.LongMax(id), a.LongSum(id)}
		empty := func() {
			for _, op := range doubles {
				g.Expect(c.Aggregate(ctx, m, op)).To(gomega.BeNil())
				calls++
			}
			for _, op := range longs {
				g.Expect(c.Aggregate(ctx, m, op)).To(gomega.BeNil())
				calls++
			}
		}
		empty()
		_, err = peer.Put(ctx, "k", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		observe(nil)
		empty()
		oldMin := os.Getenv("GO_POF_TEST_DOUBLE_MIN") == "e1bac5963b734866c8c6b563f857900f1e222dbd50b6d8f8d915edf00f3f660d"
		oldMax := os.Getenv("GO_POF_TEST_DOUBLE_MAX") == "9f661802f44e00a690eeca49901399f2244e3ee7e21a38834408d423935a1d50"
		t.Logf("DoubleMin class %s; historical initializer %t", os.Getenv("GO_POF_TEST_DOUBLE_MIN"), oldMin)
		for _, n := range []float64{math.Copysign(0, -1), math.Inf(1), math.Inf(-1), math.NaN(), -2.5} {
			_, err = peer.Put(ctx, "k", n)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			before := observe(&n)
			wants := []float64{n, n, n, n}
			if oldMin && math.IsInf(n, 1) {
				wants[0] = math.MaxFloat64
			}
			if oldMax && n <= 0 {
				wants[1] = math.SmallestNonzeroFloat64
			}
			if n == 0 {
				wants[2] = 0
				wants[3] = 0
			}
			for i, op := range doubles {
				got, err := c.Aggregate(ctx, m, a.Priority(0, 0, 0, op))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(got).NotTo(gomega.BeNil())
				sameNumericFloat(t, *got, wants[i])
				calls++
			}
			pair, err := c.Aggregate(ctx, m, a.Composite(doubles[1], doubles[2]))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(pair).NotTo(gomega.BeNil())
			g.Expect(*pair).To(gomega.HaveLen(2))
			sameNumericFloat(t, (*pair)[0].(float64), wants[1])
			sameNumericFloat(t, (*pair)[1].(float64), wants[2])
			calls++
			groups, err := c.Aggregate(ctx, m, a.GroupBy(e.Key[string](), doubles[1]))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(groups.Entries).To(gomega.HaveLen(1))
			g.Expect(groups.Entries[0].Key).To(gomega.Equal("k"))
			sameNumericFloat(t, groups.Entries[0].Value, wants[1])
			calls++
			g.Expect(observe(&n)).To(gomega.Equal(before))
		}
		g.Expect(peer.PutAll(ctx, map[string]any{"k": -2.5, "b": 1.0})).To(gomega.Succeed())
		g.Expect(c.Aggregate(ctx, m, a.Sum(id))).To(gomega.HaveValue(gomega.Equal(*big.NewRat(-3, 2))))
		g.Expect(c.Aggregate(ctx, m, a.Average(id))).To(gomega.HaveValue(gomega.Equal(*big.NewRat(-3, 4))))
		g.Expect(m.Size(ctx)).To(gomega.Equal(2))
		t.Logf("public numeric boundary assertions: %d aggregate calls, 2 decimal defaults, %d independent reads and reuse", calls, reads)
	})
}

func sameNumericFloat(t *testing.T, got, want float64) {
	t.Helper()
	if math.IsNaN(want) {
		if !math.IsNaN(got) {
			t.Fatalf("got %v, want NaN", got)
		}
		return
	}
	if math.Float64bits(got) != math.Float64bits(want) {
		t.Fatalf("got %v (%x), want %v (%x)", got, math.Float64bits(got), want, math.Float64bits(want))
	}
}

// Servers may sanitize the deserialization error. Do not require a class name
// in its text; retain the fault and prove healthy reuse in the caller instead.
func expectNumericAliasFailure(t *testing.T, err error) {
	t.Helper()
	g := gomega.NewWithT(t)
	g.Expect(err).To(gomega.HaveOccurred())
	g.Expect(errors.Is(err, pof.ErrUnsupported)).To(gomega.BeFalse())
	g.Expect(errors.Is(err, context.Canceled)).To(gomega.BeFalse())
	g.Expect(errors.Is(err, context.DeadlineExceeded)).To(gomega.BeFalse())
	g.Expect(status.Code(err)).To(gomega.BeElementOf(codes.Internal, codes.Unknown))
	t.Logf("unavailable numeric alias returned: %v", err)
}
