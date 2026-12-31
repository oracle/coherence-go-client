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
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveComparatorDirection(t *testing.T) {
	runAggregationCases(t, "direction", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		peer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer peer.Close()
		checkNegotiated(t, peer, format)
		reader, err := c.GetNamedMap[string, int32](peer, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(reader.PutAll(ctx, map[string]int32{"a": 12, "b": 7, "c": 31, "d": 12})).To(gomega.Succeed())
		id := e.Identity[int32]()
		g.Expect(c.Aggregate(ctx, reader, a.TopN[int32, int32](id, true, 3))).To(gomega.HaveValue(gomega.Equal([]int32{7, 12, 12})))
		g.Expect(c.Aggregate(ctx, reader, a.TopN[int32, int32](id, false, 3))).To(gomega.HaveValue(gomega.Equal([]int32{31, 12, 12})))
		if os.Getenv("GO_POF_TEST_SORTED") != "1" {
			return
		}
		_, err = m.Put(ctx, "null", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		for _, asc := range []bool{true, false} {
			want := []any{nil, int32(7), int32(12), int32(12), int32(31)}
			if !asc {
				want = []any{int32(31), int32(12), int32(12), int32(7), nil}
			}
			for _, order := range []e.Comparator[int32]{e.NewSafeComparator(id, asc), e.ExtractorComparator(id, asc)} {
				var got []any
				for v, err := range c.StreamValues(ctx, reader, f.Always(), c.OrderBy(order)) {
					g.Expect(err).NotTo(gomega.HaveOccurred())
					if v == nil {
						got = append(got, nil)
					} else {
						got = append(got, *v)
					}
				}
				g.Expect(got).To(gomega.Equal(want))
			}
		}
		t.Log("Verified both query constructors including mapped null")
	})
}
