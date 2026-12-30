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
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveWritableViews(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires split storage and proxy")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				g := gomega.NewWithT(t)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				name := store + "-write-view-" + uuid.NewString()
				open := func() coherence.NamedCache[string, int32] {
					s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
					g.Expect(err).NotTo(gomega.HaveOccurred())
					t.Cleanup(s.Close)
					checkNegotiated(t, s, format)
					c, err := coherence.GetNamedCache[string, int32](s, name)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					return c
				}
				source, peer := open(), open()
				defer func() { g.Expect(peer.Destroy(ctx)).To(gomega.Succeed()) }()
				_, err := peer.Put(ctx, "outside", 42)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				w, err := coherence.NewWritableQueryCache(ctx, source, filters.Equal(extractors.Key[string](), "inside"))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer w.Close()
				g.Expect(w.Put(ctx, "outside", 17)).To(gomega.BeFalse())
				g.Expect(w.Remove(ctx, "outside")).To(gomega.BeFalse())
				g.Expect(peer.Get(ctx, "outside")).To(gomega.HaveValue(gomega.Equal(int32(42))))
				g.Expect(w.Put(ctx, "inside", 0)).To(gomega.BeTrue())
				g.Expect(peer.Get(ctx, "inside")).To(gomega.HaveValue(gomega.Equal(int32(0))))
				g.Eventually(func() (bool, error) { return w.View().ContainsKey("inside") }, 4*time.Second).Should(gomega.BeTrue())
				checkViewSource(t, ctx, w, source, peer)
				checkSourceNull(t, ctx, format, store)
				g.Expect(w.Put(ctx, "inside", 99)).To(gomega.BeTrue())
				g.Expect(peer.Get(ctx, "inside")).To(gomega.HaveValue(gomega.Equal(int32(99))))
				g.Expect(w.Remove(ctx, "inside")).To(gomega.BeTrue())
				g.Expect(w.Remove(ctx, "inside")).To(gomega.BeFalse())
				g.Expect(peer.ContainsKey(ctx, "inside")).To(gomega.BeFalse())
				g.Eventually(func() (bool, error) { return w.View().ContainsKey("inside") }, 4*time.Second).Should(gomega.BeFalse())
				w.Close()
				_, err = w.Put(ctx, "inside", 1)
				g.Expect(err).To(gomega.MatchError(coherence.ErrViewClosed))
				g.Expect(source.ContainsKey(ctx, "inside")).To(gomega.BeFalse())
			})
		}
	}
}

func checkViewSource(t *testing.T, ctx context.Context, w *coherence.WritableQueryCache[string, int32], source, peer coherence.NamedCache[string, int32]) {
	t.Helper()
	g := gomega.NewWithT(t)
	g.Expect(coherence.AggregateView(ctx, w, aggregators.Count())).To(gomega.HaveValue(gomega.Equal(int64(1))))
	g.Expect(coherence.AggregateView(ctx, w.View(), aggregators.Max(extractors.Identity[int32]()))).To(gomega.HaveValue(gomega.Equal(int32(0))))
	keys := []string{"inside"}
	predicate := filters.In(extractors.Key[string](), keys)
	members, err := coherence.NewContinuousKeySet(ctx, source, predicate)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer members.Close()
	projected, err := coherence.NewProjectedQueryCache(ctx, source, predicate, func(_ context.Context, v *int32) (*string, error) { s := "constant"; return &s, nil })
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer projected.Close()
	keys[0] = "outside"
	g.Expect(coherence.AggregateView(ctx, members, aggregators.Count())).To(gomega.HaveValue(gomega.Equal(int64(1))))
	g.Expect(coherence.AggregateView(ctx, projected, aggregators.Max(extractors.Identity[int32]()))).To(gomega.HaveValue(gomega.Equal(int32(0))))
	invoke := func(key string) *bool {
		result, err := coherence.InvokeView[string, int32, bool](ctx, w, key, processors.Nop())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		return result
	}
	g.Expect(invoke("inside")).To(gomega.HaveValue(gomega.BeTrue()))
	g.Expect(invoke("outside")).To(gomega.BeNil())
	set := func(key string) {
		_, err := coherence.InvokeView[string, int32, any](ctx, w, key, processors.ConditionalPut(filters.Always(), int32(17)))
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	set("outside")
	g.Expect(peer.Get(ctx, "outside")).To(gomega.HaveValue(gomega.Equal(int32(42))))
	set("inside")
	g.Expect(peer.Get(ctx, "inside")).To(gomega.HaveValue(gomega.Equal(int32(17))))
	value, ok, err := members.GetFromSource(ctx, "inside")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(ok).To(gomega.BeTrue())
	g.Expect(value).To(gomega.HaveValue(gomega.Equal(int32(17))))
	value, ok, err = members.GetFromSource(ctx, "outside")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(ok).To(gomega.BeFalse())
	g.Expect(value).To(gomega.BeNil())
	_, err = peer.Remove(ctx, "inside")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	set("inside")
	g.Expect(peer.ContainsKey(ctx, "inside")).To(gomega.BeFalse())
	g.Expect(invoke("inside")).To(gomega.BeNil())
	members.Close()
	_, _, err = members.GetFromSource(ctx, "inside")
	g.Expect(err).To(gomega.MatchError(coherence.ErrViewClosed))
	_, err = coherence.AggregateView(ctx, members, aggregators.Count())
	g.Expect(err).To(gomega.MatchError(coherence.ErrViewClosed))
}

func checkSourceNull(t *testing.T, ctx context.Context, format, store string) {
	t.Helper()
	g := gomega.NewWithT(t)
	s, err := coherence.NewSession(ctx, coherence.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), coherence.WithPlainText(), coherence.WithFormat(format))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer s.Close()
	m, err := coherence.GetNamedMap[any, any](s, store+"-source-view-"+uuid.NewString())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { g.Expect(m.Destroy(ctx)).To(gomega.Succeed()) }()
	var null, key any = true, float64(1)
	if format == "pof" {
		null, key = int32(1), int64(1)
	}
	_, err = m.Put(ctx, null, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	_, err = m.Put(ctx, key, "value")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	v, err := coherence.NewContinuousKeySet(ctx, m, filters.Always())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer v.Close()
	initial := v.Status()
	value, ok, err := v.GetFromSource(ctx, null)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(ok).To(gomega.BeTrue())
	g.Expect(value).To(gomega.BeNil())
	value, ok, err = v.GetFromSource(ctx, key)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(ok).To(gomega.BeTrue())
	g.Expect(value).To(gomega.HaveValue(gomega.Equal("value")))
	value, ok, err = v.GetFromSource(ctx, "absent")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(ok).To(gomega.BeFalse())
	g.Expect(value).To(gomega.BeNil())
	rows, err := v.GetAllFromSource(ctx, []any{key, null, key, "absent"})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(rows).To(gomega.HaveLen(2))
	g.Expect(rows[0].Key).To(gomega.Equal(key))
	g.Expect(rows[0].Value).To(gomega.HaveValue(gomega.Equal("value")))
	g.Expect(rows[1]).To(gomega.Equal(coherence.Entry[any, *any]{Key: null}))
	count, err := coherence.AggregateViewKeys(ctx, v, []any{key}, aggregators.Count())
	if format == "pof" {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(count).To(gomega.HaveValue(gomega.Equal(int64(1))))
	} else {
		g.Expect(err).To(gomega.HaveOccurred())
		g.Expect(count).To(gomega.BeNil())
	}
	g.Expect(v.Status().Bytes).To(gomega.Equal(initial.Bytes))
}
