/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"os"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A successful ConditionalPut can return nil even if its operand was lost.
// Compare stored frames with ordinary Put through a separate v0 observer.
func TestLiveConditionalOperands(t *testing.T) {
	runAggregationCases(t, "operands", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		conn, err := grpc.NewClient(os.Getenv("GO_POF_TEST_ADDRESS"), grpc.WithTransportCredentials(insecure.NewCredentials()))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer func() { g.Expect(conn.Close()).To(gomega.Succeed()) }()
		client := v0.NewNamedCacheServiceClient(conn)
		key := []byte{0x15, '"', 'k', '"'}
		if format == "pof" {
			key = []byte{0x15, 0x4e, 1, 'k'}
		}
		observe := func() []byte {
			t.Helper()
			reply, err := client.Get(ctx, &v0.GetRequest{Cache: m.Name(), Format: format, Key: key})
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(reply.GetPresent()).To(gomega.BeTrue())
			g.Expect(reply.GetValue()).NotTo(gomega.BeEmpty())
			return reply.GetValue()
		}
		verifyOperand(t, ctx, m, observe, int32(0))
		verifyOperand(t, ctx, m, observe, false)
		verifyOperand(t, ctx, m, observe, "")
		verifyOperand(t, ctx, m, observe, int32(7))
		verifyOperand[any](t, ctx, m, observe, nil)
	})
}

func verifyOperand[V any](t *testing.T, ctx context.Context, m c.NamedMap[string, any], observe func() []byte, v V) {
	t.Helper()
	g := gomega.NewWithT(t)
	_, err := m.Put(ctx, "k", v)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	want := observe()
	for _, p := range []processors.Processor{processors.ConditionalPut(filters.Always(), v), processors.ConditionalPutReturning(filters.Always(), v)} {
		_, err = m.Put(ctx, "k", int32(42))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		prior, err := c.Invoke[string, any, int32](ctx, m, "k", processors.ConditionalPutReturning(filters.Never(), v))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(prior).To(gomega.HaveValue(gomega.Equal(int32(42))))
		g.Expect(c.Invoke[string, any, int32](ctx, m, "k", p)).To(gomega.BeNil())
		if got := observe(); !bytes.Equal(got, want) {
			t.Fatalf("put %T(%v) stored %x, want %x", v, v, got, want)
		}
	}
	_, err = m.Remove(ctx, "k")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(c.InvokeAllKeysBlind(ctx, m, []string{"k"}, processors.ConditionalPut(filters.Always(), v))).To(gomega.Succeed())
	g.Expect(observe()).To(gomega.Equal(want))
}
