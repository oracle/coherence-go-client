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

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
)

func TestLiveNearSnapshot(t *testing.T) {
	runAggregationCases(t, "nearsnapshot", func(t *testing.T, ctx context.Context, writer *c.Session, m c.NamedMap[string, any], format, _ string) {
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
		g := gomega.NewWithT(t)
		opts := c.NearCacheOptions{HighUnits: 2, TTL: time.Minute, InvalidationStrategy: c.ListenNone}
		reader, err := c.NewNearReader(ctx, r, opts)
		check(err)
		defer reader.Close()
		read := func(key string, want int32) {
			t.Helper()
			v, e := reader.Get(ctx, key)
			check(e)
			if v == nil || *v != want {
				t.Fatalf("unexpected value for %s: %v", key, v)
			}
		}
		read("v", 42)
		if format == "pof" {
			raw, e := c.NewEncodedNearReader(ctx, r, c.NearCacheOptions{HighUnitsMemory: 32, TTL: time.Minute, InvalidationStrategy: c.ListenNone})
			check(e)
			defer raw.Close()
			for range 2 {
				v, e := raw.Get(ctx, "n")
				check(e)
				if v == nil || string(v.Bytes()) != "\x15\x64" {
					t.Fatal("lost null frame")
				}
			}
			g.Expect(raw.Stats().GetCacheHits()).To(gomega.Equal(int64(1)))
			raw.Close()
		}
		_, err = m.Put(ctx, "v", int32(43))
		check(err)
		g.Expect(r.Get(ctx, "v")).To(gomega.HaveValue(gomega.Equal(int32(43))))
		read("v", 42)
		g.Expect(reader.Stats().GetCacheHits()).To(gomega.Equal(int64(1)))
		_, err = r.Put(ctx, "v", 44)
		check(err)
		read("v", 44)
		rows, err := reader.GetAll(ctx, []string{"v", "n", "z", "missing"})
		check(err)
		g.Expect(rows).To(gomega.HaveLen(3))
		g.Expect(reader.Stats().Size()).To(gomega.Equal(2))
		check(m.Truncate(ctx))
		g.Eventually(reader.Stats().Size, "5s").Should(gomega.BeZero())
		g.Expect(reader.Get(ctx, "v")).To(gomega.BeNil())
		_, err = m.Put(ctx, "v", int32(45))
		check(err)
		read("v", 45)
		opts.TTL = 256 * time.Millisecond
		short, err := c.NewNearReader(ctx, r, opts)
		check(err)
		defer short.Close()
		g.Expect(short.Get(ctx, "v")).To(gomega.HaveValue(gomega.Equal(int32(45))))
		_, err = m.Put(ctx, "v", int32(46))
		check(err)
		g.Eventually(short.Stats().Size, "5s").Should(gomega.BeZero())
		g.Expect(short.Get(ctx, "v")).To(gomega.HaveValue(gomega.Equal(int32(46))))
		read("v", 45)
		short.Close()
		reader.Close()
		checkNearNoneDestroy(t, ctx, writer, peer, r, m.Name()+"-retire", opts)
	})
}

func checkNearNoneDestroy(t *testing.T, ctx context.Context, writer, peer *c.Session, source c.NamedMap[string, int32], name string, opts c.NearCacheOptions) {
	g := gomega.NewWithT(t)
	first, err := c.GetNamedMap[string, int32](peer, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	reader, err := c.NewNearReader(ctx, first, opts)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer reader.Close()
	_, err = first.Put(ctx, "v", 31)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(reader.Get(ctx, "v")).To(gomega.HaveValue(gomega.Equal(int32(31))))
	other, err := c.GetNamedMap[string, int32](writer, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(other.Destroy(ctx)).To(gomega.Succeed())
	g.Eventually(reader.Closed, "5s").Should(gomega.BeTrue())
	next, err := c.GetNamedMap[string, int32](peer, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { g.Expect(next.Destroy(ctx)).To(gomega.Succeed()) }()
	fresh, err := c.NewNearReader(ctx, next, opts)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer fresh.Close()
	g.Expect(fresh.Get(ctx, "v")).To(gomega.BeNil())
	g.Expect(source.Get(ctx, "v")).To(gomega.HaveValue(gomega.Equal(int32(46))))
}
