/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"os"
	"testing"
)

func TestLiveNullableView(t *testing.T) {
	runAggregationCases(t, "nullableview", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		check := func(err error) {
			t.Helper()
			if err != nil {
				t.Fatal(err)
			}
		}
		peer, err := c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format))
		check(err)
		defer peer.Close()
		checkNegotiated(t, peer, format)
		r, err := c.GetNamedMap[string, int32](peer, m.Name())
		check(err)
		check(m.PutAll(ctx, map[string]any{"n": nil, "z": int32(0), "v": int32(42)}))
		view, err := c.NewContinuousQueryCache(ctx, r, filters.Always())
		check(err)
		defer view.Close()
		idx, err := view.Index(4096)
		check(err)
		defer idx.Close()
		g := gomega.NewWithT(t)
		verify := func(null, zero string) {
			t.Helper()
			g.Eventually(func() []string { keys, e := idx.Keys(nil); check(e); return keys }, "5s").Should(gomega.Equal([]string{null}))
			snapshot, e := view.NullableSnapshot()
			check(e)
			g.Expect(snapshot).To(gomega.HaveLen(3))
			g.Expect(snapshot).To(gomega.HaveKeyWithValue(null, gomega.BeNil()))
			g.Expect(snapshot[zero]).To(gomega.HaveValue(gomega.Equal(int32(0))))
			*snapshot[zero] = 81
			for _, k := range []string{"missing", null, zero} {
				v, present, e := view.Lookup(k)
				check(e)
				if present != (k != "missing") || (v == nil) != (k != zero) || v != nil && *v != 0 {
					t.Fatalf("%s: %v %v", k, v, present)
				}
			}
		}
		verify("n", "z")
		_, err = m.Put(ctx, "n", int32(0))
		check(err)
		_, err = m.Put(ctx, "z", nil)
		check(err)
		verify("z", "n")
		id := extractors.Identity[int32]()
		set := []int32{3, 7}
		scope := filters.And(filters.Equal(extractors.Key[string](), "v"), filters.Or(filters.In(id, set), filters.Greater(id, int32(40))))
		w, err := c.NewProposedQueryCache(ctx, r, scope)
		check(err)
		defer w.Close()
		set[0] = 4
		g.Expect(w.Put(ctx, "n", 3)).To(gomega.BeFalse())
		_, err = w.PutAll(ctx, []c.Entry[string, int32]{{Key: "v", Value: 3}, {Key: "n", Value: 4}})
		g.Expect(err).To(gomega.MatchError(c.ErrViewProposal))
		g.Expect(r.Get(ctx, "v")).To(gomega.HaveValue(gomega.Equal(int32(42))))
		g.Expect(w.Put(ctx, "v", 3)).To(gomega.BeTrue())
		g.Expect(w.Put(ctx, "v", 41)).To(gomega.BeTrue())
		g.Expect(r.Get(ctx, "v")).To(gomega.HaveValue(gomega.Equal(int32(41))))
		view.Close()
		_, _, err = view.Lookup("v")
		g.Expect(err).To(gomega.MatchError(c.ErrViewClosed))
	})
}
