/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// QueryPager requires a proxy with #228 and #248. Deliberately opt in
// separately from the ordinary single-stream page controls.
func TestLiveQueryPager(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" || os.Getenv("GO_POF_TEST_LIMIT") != "1" {
		t.Skip("requires server LimitFilter support")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				g := gomega.NewWithT(t)
				ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
				defer cancel()
				s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer s.Close()
				checkNegotiated(t, s, format)
				m, err := coherence.GetNamedCache[string, int32](s, store+"-pages-"+uuid.NewString())
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer func() { g.Expect(m.Destroy(ctx)).To(gomega.Succeed()) }()
				all := map[string]int32{}
				for i, v := range []int32{0, 10, 1, 2, 2, 20, 2, 3, 4} {
					k := fmt.Sprint(i)
					_, err := m.Put(ctx, k, v)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					if v > 0 {
						all[k] = v
					}
				}
				f := filters.Greater(extractors.Identity[int32](), int32(0))
				order := coherence.OrderBy(extractors.Safe[int32](true))
				expected := []int32{1, 2, 2, 2, 3, 4, 10, 20}
				for _, orders := range [][]coherence.QueryOrder{nil, {order}} {
					entries, err := coherence.NewEntryPager(m, f, 2, orders...)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					got := map[string]int32{}
					for i := range 5 {
						rows, err := entries.Next(ctx)
						g.Expect(err).NotTo(gomega.HaveOccurred())
						g.Expect(rows).To(gomega.HaveLen(min(2, 8-2*i)))
						for j, row := range rows {
							g.Expect(row.Value).NotTo(gomega.BeNil())
							if len(orders) > 0 {
								g.Expect(*row.Value).To(gomega.Equal(expected[2*i+j]))
							}
							got[row.Key] = *row.Value
						}
					}
					g.Expect(got).To(gomega.Equal(all))
					g.Expect(entries.Previous(ctx)).To(gomega.HaveLen(2))
					g.Expect(entries.Page(ctx, 0)).To(gomega.HaveLen(2))
				}
				keys, err := coherence.NewKeyPager(m, f, 3)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				var found []string
				for _, n := range []int{3, 3, 2, 0} {
					page, err := keys.Next(ctx)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					g.Expect(page).To(gomega.HaveLen(n))
					found = append(found, page...)
				}
				g.Expect(found).To(gomega.ConsistOf("1", "2", "3", "4", "5", "6", "7", "8"))
				values, err := coherence.NewValuePager(m, f, 2, order)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				for _, n := range []int{2, 0, 1, 3, 4} {
					page, err := values.Page(ctx, n)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					g.Expect(page).To(gomega.HaveLen(min(2, 8-2*n)))
					for j, v := range page {
						g.Expect(v).To(gomega.HaveValue(gomega.Equal(expected[2*n+j])))
					}
				}
				_, err = m.Put(ctx, "new", 1)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(values.Page(ctx, 0)).To(gomega.ConsistOf(gomega.HaveValue(gomega.Equal(int32(1))), gomega.HaveValue(gomega.Equal(int32(1)))))
				t.Run("moving-offset", func(t *testing.T) { checkMovingOffset(t, ctx, m, order) })
			})
		}
	}
}

// Use unique ranks so a moving offset cannot be confused with tie order.
func checkMovingOffset(t *testing.T, ctx context.Context, m coherence.NamedCache[string, int32], order coherence.QueryOrder) {
	g := gomega.NewWithT(t)
	g.Expect(m.Clear(ctx)).To(gomega.Succeed())
	g.Expect(m.PutAll(ctx, map[string]int32{"a": 10, "b": 20, "c": 30, "d": 40, "excluded": -1})).To(gomega.Succeed())
	p, err := coherence.NewEntryPager(m, filters.Greater(extractors.Identity[int32](), int32(0)), 2, order)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	page := func(fetch func(context.Context) ([]coherence.Entry[string, *int32], error), want ...string) {
		t.Helper()
		rows, err := fetch(ctx)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(len(want)))
		for i, row := range rows {
			g.Expect(row.Key).To(gomega.Equal(want[i]))
			g.Expect(m.Get(ctx, row.Key)).To(gomega.Equal(row.Value))
		}
	}
	page(p.Next, "a", "b")
	_, err = m.Put(ctx, "early", 5)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	// b now falls on both sides of the page boundary.
	page(p.Next, "b", "c")
	page(p.Previous, "early", "a")
	for _, key := range []string{"early", "a"} {
		_, err = m.Remove(ctx, key)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	// b and c moved to page zero. The short page ends forward navigation.
	page(p.Next, "d")
	_, err = m.Put(ctx, "late", 50)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	page(p.Next)
	page(p.Previous, "b", "c")
	page(p.Next, "d", "late")
	page(p.Next)
	page(p.Previous, "d", "late")
}
