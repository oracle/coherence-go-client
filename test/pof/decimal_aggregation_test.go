/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	_ "embed"
	"encoding/json"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/decimal.hex
var decimalFrames string

func TestDecimalControls(t *testing.T) {
	g := gomega.NewWithT(t)
	frames := map[string][]byte{}
	checkFrames(t, decimalFrames, "d762fdfb04aff7e0b67c22ecdc2f67ac365ed57fdff99b1301e04618cdf63c12", func(name string, data []byte) { frames[name] = data })
	codec := pof.NewCodec(nil)
	id := e.Identity[pof.BigDecimal]()
	for name, agent := range map[string]a.Aggregator[pof.Decimal]{"min": a.DecimalMin(id), "max": a.DecimalMax(id), "sum": a.DecimalSum(id), "average": a.DecimalAverage(id)} {
		g.Expect(codec.MarshalControl(agent)).To(gomega.Equal(frames[name]))
		_, err := json.Marshal(agent)
		g.Expect(err).To(gomega.MatchError(pof.ErrUnsupported))
	}
	for name, want := range map[string]pof.Decimal{"large": decimalResult(900719925474099300, 2), "total": decimalResult(900719925474099301, 2), "third": decimalResult(33333333, 8)} {
		g.Expect(a.DecodePOFResult(a.DecimalMax(id), codec, frames[name])).To(gomega.HaveValue(gomega.Equal(want)))
	}
	_, err := codec.MarshalControl(a.DecimalSum(nil))
	g.Expect(err).To(gomega.HaveOccurred())
}

func decimalResult(unscaled int64, scale int32) pof.Decimal {
	var d pof.Decimal
	d.Unscaled.SetInt64(unscaled)
	d.Scale = scale
	return d
}

func TestLiveDecimalAggregators(t *testing.T) {
	runAggregationCases(t, "decimal", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		id := e.Identity[pof.BigDecimal]()
		sum, avg, minOp, maxOp := a.DecimalSum(id), a.DecimalAverage(id), a.DecimalMin(id), a.DecimalMax(id)
		if format == "json" {
			_, err := c.Aggregate(ctx, m, sum)
			g.Expect(err).To(gomega.MatchError(pof.ErrUnsupported))
			g.Expect(m.Size(ctx)).To(gomega.Equal(0))
			return
		}
		for _, op := range []a.Aggregator[pof.Decimal]{sum, avg, minOp, maxOp} {
			g.Expect(c.Aggregate(ctx, m, op)).To(gomega.BeNil())
		}
		put := func(k string, unscaled int64, scale int32) {
			_, err := m.Put(ctx, k, pof.BigDecimal{Unscaled: pof.BigIntegerOf(unscaled), Scale: scale})
			g.Expect(err).NotTo(gomega.HaveOccurred())
		}
		_, err := m.Put(ctx, "absent", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(c.Aggregate(ctx, m, avg)).To(gomega.BeNil())
		put("a", 900719925474099300, 2)
		put("b", 1, 2)
		g.Expect(c.Aggregate(ctx, m, maxOp)).To(gomega.HaveValue(gomega.Equal(decimalResult(900719925474099300, 2))))
		g.Expect(c.Aggregate(ctx, m, minOp)).To(gomega.HaveValue(gomega.Equal(decimalResult(1, 2))))
		g.Expect(c.Aggregate(ctx, m, a.Priority(0, 0, 0, sum))).To(gomega.HaveValue(gomega.Equal(decimalResult(900719925474099301, 2))))
		g.Expect(c.AggregateKeys(ctx, m, []string{"b", "absent"}, sum)).To(gomega.HaveValue(gomega.Equal(decimalResult(1, 2))))
		parts, err := c.Aggregate(ctx, m, a.Composite(sum, minOp, maxOp))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(*parts).To(gomega.Equal([]any{decimalResult(900719925474099301, 2), decimalResult(1, 2), decimalResult(900719925474099300, 2)}))
		g.Expect(m.Clear(ctx)).To(gomega.Succeed())
		put("a", 1, 0)
		put("b", 0, 0)
		put("c", 0, 0)
		g.Expect(c.Aggregate(ctx, m, avg)).To(gomega.HaveValue(gomega.Equal(decimalResult(33333333, 8))))
		groups, err := c.Aggregate(ctx, m, a.GroupBy(e.Key[string](), maxOp))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		want := map[string]int64{"a": 1, "b": 0, "c": 0}
		for _, row := range groups.Entries {
			coefficient, ok := want[row.Key]
			g.Expect(ok).To(gomega.BeTrue())
			expected := decimalResult(coefficient, 0)
			g.Expect(row.Value.Unscaled.Cmp(&expected.Unscaled)).To(gomega.BeZero())
			g.Expect(row.Value.Scale).To(gomega.Equal(expected.Scale))
			delete(want, row.Key)
		}
		g.Expect(want).To(gomega.BeEmpty())
		put("b", 1, 0)
		g.Expect(c.Aggregate(ctx, m, maxOp)).To(gomega.HaveValue(gomega.Equal(decimalResult(1, 0))))
		put("c", -25, 1)
		g.Expect(c.Aggregate(ctx, m, minOp)).To(gomega.HaveValue(gomega.Equal(decimalResult(-25, 1))))
	})
}
