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
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Only valid supported operations reach the live server. Malformed final
// controls and method-invocation arguments are covered by scripted transports
// in TestFinalJSONOperationStopsDispatch, without sending malformed requests.
func TestLiveOperationOperands(t *testing.T) {
	runAggregationCases(t, "operation-operands", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		conn, err := grpc.NewClient(os.Getenv("GO_POF_TEST_ADDRESS"), grpc.WithTransportCredentials(insecure.NewCredentials()))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer func() { g.Expect(conn.Close()).To(gomega.Succeed()) }()
		observer := v0.NewNamedCacheServiceClient(conn)
		var keys c.Serializer[string] = c.NewSerializer[string]("json")
		if format == "pof" {
			keys = pof.NewKeySerializer[string](nil)
		}
		observe := func(key string) []byte {
			t.Helper()
			frame, err := keys.Serialize(key)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			reply, err := observer.Get(ctx, &v0.GetRequest{Cache: m.Name(), Format: format, Key: frame})
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(reply.GetPresent()).To(gomega.BeTrue())
			g.Expect(reply.GetValue()).NotTo(gomega.BeEmpty())
			return reply.GetValue()
		}
		put := func(key string, value any) {
			t.Helper()
			_, err := m.Put(ctx, key, value)
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		expected := func(value any) []byte {
			t.Helper()
			put("reference", value)
			return observe("reference")
		}

		put("k", int32(7))
		seven := observe("k")
		g.Expect(c.Invoke[string, any, int32](ctx, m, "k", p.Increment("", int32(0)))).To(gomega.HaveValue(gomega.Equal(int32(7))))
		g.Expect(observe("k")).To(gomega.Equal(seven))
		zero := expected(int32(0))
		var multiply p.Processor = p.Multiply("", int32(0))
		if format == "json" {
			// The factory omits its absent manipulator. Explicit JSON null
			// must retain the same whole-value operation after final checks.
			multiply = encodedWrite{p.Nop(), `{"@class":"processor.NumberMultiplier","manipulator":null,"multiplier":0}`}
		}
		g.Expect(c.Invoke[string, any, int32](ctx, m, "k", multiply)).To(gomega.HaveValue(gomega.Equal(int32(0))))
		g.Expect(observe("k")).To(gomega.Equal(zero))

		// A nonempty literal dotted name is not a JavaBean path. Keep the
		// updater/extractor distinction without adding traversal here.
		const literal = "score.value"
		var before, after any = map[string]any{literal: int32(7)}, map[string]any{literal: int32(9)}
		if format == "pof" {
			before = pof.Map{{Key: literal, Value: int32(7)}}
			after = pof.Map{{Key: literal, Value: int32(9)}}
		}
		want := expected(after)
		put("k", before)
		g.Expect(c.Invoke[string, any, bool](ctx, m, "k", p.UpdateLiteral(literal, int32(9)))).To(gomega.HaveValue(gomega.BeTrue()))
		g.Expect(observe("k")).To(gomega.Equal(want))

		if format == "json" {
			checkWholeValueJSONUpdates(t, ctx, m, put, observe, expected)
		}
		// A valid ordinary processor still works after the nullable cases.
		want = expected(int32(8))
		put("k", int32(7))
		g.Expect(c.Invoke[string, any, int32](ctx, m, "k", p.Increment("", int32(1)))).To(gomega.HaveValue(gomega.Equal(int32(8))))
		g.Expect(observe("k")).To(gomega.Equal(want))
	})
}

func checkWholeValueJSONUpdates(t *testing.T, ctx context.Context, m c.NamedMap[string, any], put func(string, any), observe func(string) []byte, expected func(any) []byte) {
	t.Helper()
	g := gomega.NewWithT(t)
	for _, tc := range []struct {
		raw    string
		value  any
		absent bool
	}{
		{`{"@class":"processor.UpdaterProcessor","value":11}`, int32(11), false},
		{`{"@class":"processor.UpdaterProcessor","updater":null,"value":null}`, nil, false},
		{`{"@class":"processor.UpdaterProcessor"}`, nil, true},
	} {
		want := expected(tc.value)
		if tc.absent {
			_, err := m.Remove(ctx, "k")
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(m.ContainsKey(ctx, "k")).To(gomega.BeFalse())
		} else {
			put("k", int32(7))
		}
		g.Expect(c.Invoke[string, any, bool](ctx, m, "k", encodedWrite{p.Nop(), tc.raw})).To(gomega.HaveValue(gomega.BeTrue()))
		// OptionalValue presence must stay true even when the stored value
		// is JSON null; a decoded nil alone cannot establish membership.
		g.Expect(observe("k")).To(gomega.Equal(want))
	}
}
