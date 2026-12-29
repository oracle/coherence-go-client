/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

type projectedResult struct {
	view *coherence.ProjectedQueryCache[string, int32, int64]
	err  error
}

func (p *viewProxy) project(t *testing.T, m coherence.NamedMap[string, int32], fn func(context.Context, *int32) (*int64, error), opts ...coherence.ViewOption) (<-chan projectedResult, viewCall, viewCall) {
	t.Helper()
	done := make(chan projectedResult, 1)
	go func() {
		v, err := coherence.NewProjectedQueryCache(t.Context(), m, filters.Always(), fn, opts...)
		done <- projectedResult{v, err}
	}()
	p.subscription(t, 0x14).ack(t)
	update := p.subscription(t, 0x29)
	update.ack(t)
	scan, _ := p.query(t, 0)
	return done, update, scan
}

func TestProjectedViewRepair(t *testing.T) {
	g := gomega.NewWithT(t)
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedMap[string, int32](s, "test")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	project := func(_ context.Context, x *int32) (*int64, error) {
		if x == nil {
			return nil, nil
		}
		result := int64(*x % 10)
		return &result, nil
	}
	done, up, scan := p.project(t, m, project, coherence.WithViewCapacity(3, 32), coherence.WithViewVerification(250*time.Millisecond))
	scan.row(t, "n", "null")
	scan.row(t, "a", "123456789")
	for i := 0; i < 257; i++ {
		up.update(t, strconv.Itoa(i), "12")
	}
	scan.ack(t)
	first, keys := p.query(t, 256)
	k := keys[0]
	first.row(t, k, "13")
	first.ack(t)
	last, _ := p.query(t, 1)
	up.update(t, k, "14")
	last.ack(t)
	again, dirty := p.query(t, 1)
	g.Expect(dirty).To(gomega.Equal([]string{k}))
	select {
	case <-done:
		t.Fatal("published an incomplete projection")
	default:
	}
	again.row(t, k, "14")
	again.ack(t)
	res := <-done
	g.Expect(res.err).NotTo(gomega.HaveOccurred())
	v := res.view
	defer v.Close()
	g.Expect(v.Status().Bytes).To(gomega.Equal(4 + 4 + len(k) + 3 + 2 + 2))
	n, present, err := v.Get("n")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(present).To(gomega.BeTrue())
	g.Expect(n).To(gomega.BeNil())
	check := func(want int64) {
		t.Helper()
		x, found, err := v.Get(k)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(found).To(gomega.BeTrue())
		g.Expect(x).To(gomega.HaveValue(gomega.Equal(want)))
	}
	check(4)
	// Changing unprojected digits must not force a resync.
	verify, _ := p.query(t, 0)
	verify.row(t, "n", "null")
	verify.row(t, "a", "19")
	verify.row(t, k, "24")
	verify.ack(t)
	next, _ := p.query(t, 0)
	g.Expect(v.Status().Generation).To(gomega.Equal(uint64(1)))
	next.row(t, k, "25")
	next.ack(t)
	p.subscription(t, 0x14).ack(t)
	p.subscription(t, 0x29).ack(t)
	image, _ := p.query(t, 0)
	_, err = v.ContainsKey(k)
	g.Expect(errors.Is(err, coherence.ErrViewUnavailable)).To(gomega.BeTrue())
	image.row(t, k, "25")
	image.ack(t)
	g.Expect(v.WaitReady(t.Context())).To(gomega.Succeed())
	check(5)
}

func TestProjectedViewFailure(t *testing.T) {
	g := gomega.NewWithT(t)
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedMap[string, int32](s, "test")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	denied := errors.New("mapping failed")
	project := func(_ context.Context, x *int32) (*int64, error) {
		if *x < 0 {
			return nil, denied
		}
		result := int64(*x)
		return &result, nil
	}
	_, err = coherence.NewProjectedQueryCache[string, int32, int64](t.Context(), m, filters.Always(), nil)
	g.Expect(err).To(gomega.HaveOccurred())
	done, _, scan := p.project(t, m, project)
	scan.row(t, "a", "42")
	scan.row(t, "b", "-1")
	scan.ack(t)
	res := <-done
	g.Expect(errors.Is(res.err, denied)).To(gomega.BeTrue())
	g.Expect(res.view).To(gomega.BeNil())

	// The 7 bytes of the pending event fit, but the additional projected
	// bytes do not. Nothing from this batch is visible during recovery.
	done, up, scan := p.project(t, m, project, coherence.WithViewBufferBytes(7), coherence.WithViewRecovery(5*time.Second, 1))
	scan.row(t, "a", "12")
	scan.ack(t)
	res = <-done
	g.Expect(res.err).NotTo(gomega.HaveOccurred())
	v := res.view
	defer v.Close()
	up.update(t, "a", "13")
	p.subscription(t, 0x14).ack(t)
	p.subscription(t, 0x29).ack(t)
	image, _ := p.query(t, 0)
	g.Expect(errors.Is(v.Status().LastError, coherence.ErrViewCapacity)).To(gomega.BeTrue())
	_, err = v.Snapshot()
	g.Expect(errors.Is(err, coherence.ErrViewUnavailable)).To(gomega.BeTrue())
	image.row(t, "a", "13")
	image.ack(t)
	g.Expect(v.WaitReady(t.Context())).To(gomega.Succeed())
}
