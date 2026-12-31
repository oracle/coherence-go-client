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
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveJSONNumbers(t *testing.T) {
	runAggregationCases(t, "json-numbers", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		s, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format), c.WithJSONNumbers())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer s.Close()
		checkNegotiated(t, s, format)
		r, err := c.GetNamedMap[string, any](s, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		const a int64 = 1 << 53
		g.Expect(m.PutAll(ctx, map[string]any{"a": a, "b": a + 1})).To(gomega.Succeed())
		want := map[string]any{"a": a, "b": a + 1}
		if format == "json" {
			want = map[string]any{"a": json.Number("9007199254740992"), "b": json.Number("9007199254740993")}
			g.Expect(m.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(float64(a))))
		}
		id := extractors.Identity[int64]()
		ex := processors.ExtractWith(id)
		for key, v := range want {
			g.Expect(r.Get(ctx, key)).To(gomega.HaveValue(gomega.Equal(v)))
			g.Expect(c.Invoke[string, any, any](ctx, r, key, ex)).To(gomega.HaveValue(gomega.Equal(v)))
		}
		results := map[string]any{}
		for row, e := range c.StreamInvokeAllKeys[string, any, any](ctx, r, []string{"a", "b"}, ex) {
			g.Expect(e).NotTo(gomega.HaveOccurred())
			g.Expect(row.Value).NotTo(gomega.BeNil())
			results[row.Key] = *row.Value
		}
		g.Expect(results).To(gomega.Equal(want))
		pair := processors.ExtractWith(id).AndThen(processors.ExtractWith(id))
		g.Expect(c.Invoke[string, any, []any](ctx, r, "b", pair)).To(gomega.HaveValue(gomega.Equal([]any{want["b"], want["b"]})))
		g.Expect(c.Invoke[string, any, int64](ctx, r, "b", ex)).To(gomega.HaveValue(gomega.Equal(a + 1)))
	})
}
