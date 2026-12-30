/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestWritableViewReconcilesFailedWrite(t *testing.T) {
	g := gomega.NewWithT(t)
	p, s := startViewProxy(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	m, err := coherence.GetNamedMap[string, int32](s, "test")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	keys := []string{"allowed"}
	done := make(chan error, 1)
	var w *coherence.WritableQueryCache[string, int32]
	go func() {
		var e error
		w, e = coherence.NewWritableQueryCache(ctx, m, filters.In(extractors.Key[string](), keys))
		done <- e
	}()
	scan := func() viewCall {
		p.subscription(t, 0x14).ack(t)
		p.subscription(t, 0x29).ack(t)
		q, _ := p.query(t, 0)
		return q
	}
	scan().ack(t)
	g.Eventually(done, 4*time.Second).Should(gomega.Receive(&err))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer w.Close()
	keys[0] = "other"
	first := w.View().Status().Generation
	go func() {
		_, err := w.Put(ctx, "allowed", 0)
		done <- err
	}()
	invoke := p.next(t)
	g.Expect(bytes.Count(invoke.agent, []byte(`"allowed"`))).To(gomega.Equal(2))
	g.Expect(bytes.Contains(invoke.agent, []byte(`"other"`))).To(gomega.BeFalse())
	g.Expect(bytes.Contains(invoke.agent, []byte(`"value":0`))).To(gomega.BeTrue())
	invoke.row(t, "allowed", "[true,null]")
	invoke.reject(t)
	g.Eventually(done, 4*time.Second).Should(gomega.Receive(&err))
	g.Expect(err).To(gomega.HaveOccurred())
	q := scan() // no second invocation after the uncertain result
	_, err = w.View().Snapshot()
	g.Expect(err).To(gomega.MatchError(coherence.ErrViewUnavailable))
	q.row(t, "allowed", "0")
	q.ack(t)
	g.Expect(w.View().WaitReady(ctx)).To(gomega.Succeed())
	g.Expect(w.View().Status().Generation).To(gomega.BeNumerically(">", first))
	g.Expect(w.View().ContainsKey("allowed")).To(gomega.BeTrue())
}

func TestViewReadScopeAndRetirement(t *testing.T) {
	g := gomega.NewWithT(t)
	p, s := startViewProxy(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	m, err := coherence.GetNamedMap[string, int32](s, "source")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	names := []string{"allowed"}
	started := make(chan error, 1)
	var keys *coherence.ContinuousKeySet[string, int32]
	go func() {
		var e error
		keys, e = coherence.NewContinuousKeySet(ctx, m, filters.In(extractors.Key[string](), names))
		started <- e
	}()
	p.subscription(t, 0x14).ack(t)
	p.subscription(t, 0x09).ack(t)
	initial, _ := p.query(t, 0)
	initial.key(t, "allowed")
	initial.ack(t)
	g.Eventually(started, 4*time.Second).Should(gomega.Receive(&err))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer keys.Close()
	names[0] = "rejected"

	sums := make(chan error, 1)
	go func() {
		_, err := coherence.AggregateView(ctx, keys, aggregators.Count())
		sums <- err
	}()
	call := p.next(t)
	g.Expect(call.filter).To(gomega.Equal(initial.filter))
	g.Expect(string(call.agent)).To(gomega.ContainSubstring("Count"))
	call.reject(t)
	g.Eventually(sums, 4*time.Second).Should(gomega.Receive(&err))
	g.Expect(err).To(gomega.HaveOccurred())
	g.Expect(keys.Size()).To(gomega.Equal(1))

	type answer struct {
		value   *int32
		present bool
		err     error
	}
	done := make(chan answer, 1)
	read := func(ctx context.Context) {
		value, ok, err := keys.GetFromSource(ctx, "allowed")
		done <- answer{value, ok, err}
	}
	go read(ctx)
	q, requested := p.query(t, 1)
	g.Expect(requested).To(gomega.Equal([]string{"allowed"}))
	g.Expect(q.keysOnly).To(gomega.BeFalse())
	g.Expect(bytes.Contains(q.filter, initial.filter[1:])).To(gomega.BeTrue())
	q.row(t, "allowed", "17")
	q.reject(t)
	var result answer
	g.Eventually(done, 4*time.Second).Should(gomega.Receive(&result))
	g.Expect(result.err).To(gomega.HaveOccurred())
	g.Expect(result.present).To(gomega.BeFalse())
	g.Expect(result.value).To(gomega.BeNil())
	g.Expect(keys.Size()).To(gomega.Equal(1))

	held, stop := context.WithCancel(ctx)
	go read(held)
	late, _ := p.query(t, 1)
	stop()
	g.Eventually(done, 4*time.Second).Should(gomega.Receive(&result))
	g.Expect(result.err).To(gomega.MatchError(context.Canceled))
	late.row(t, "allowed", "42")
	late.ack(t)
	go read(ctx)
	fresh, _ := p.query(t, 1)
	fresh.row(t, "allowed", "33")
	keys.Close()
	g.Eventually(done, 4*time.Second).Should(gomega.Receive(&result))
	g.Expect(result.err).To(gomega.MatchError(coherence.ErrViewClosed))
	g.Expect(result.present).To(gomega.BeFalse())
	g.Expect(result.value).To(gomega.BeNil())
	fresh.ack(t)
}
