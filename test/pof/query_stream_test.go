/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
)

func TestQueryIterators(t *testing.T) {
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprint("v", protocol), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			addr, _, p := startProxy(t, "127.0.0.1:0", protocol, 0)
			s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithScope("json"))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			m, err := coherence.GetNamedMap[string, int32](s, "iterators")
			if err != nil {
				t.Fatal(err)
			}
			t.Run("pages", func(t *testing.T) { exerciseFilteredPages(t, ctx, protocol, p, m) })
			var nilOrder *extractors.SafeComparator[int32]
			asc := coherence.OrderBy(extractors.Safe[int32](true))
			for _, orders := range [][]coherence.QueryOrder{{{}}, {coherence.OrderBy[int32](nilOrder)}, {asc, asc}} {
				p.queries <- scriptedQuery{rows: 1}
				var failures int
				for _, err := range coherence.StreamValues(ctx, m, aboveTen(), orders...) {
					if err == nil {
						t.Fatal("invalid order accepted")
					}
					failures++
				}
				if failures != 1 || len(p.queries) != 1 {
					t.Fatal("missing or multiple orders must fail before dispatch")
				}
				<-p.queries
			}
			t.Run("keys", func(t *testing.T) {
				exerciseQuery(t, ctx, protocol, p, func(ctx context.Context) iter.Seq2[string, error] { return coherence.StreamKeys(ctx, m, aboveTen()) })
			})
			t.Run("values", func(t *testing.T) {
				exerciseQuery(t, ctx, protocol, p, func(ctx context.Context) iter.Seq2[*int32, error] { return coherence.StreamValues(ctx, m, aboveTen()) })
			})
			t.Run("entries", func(t *testing.T) {
				exerciseQuery(t, ctx, protocol, p, func(ctx context.Context) iter.Seq2[coherence.Entry[string, *int32], error] {
					return coherence.StreamEntries(ctx, m, aboveTen())
				})
			})
			// The view repair path stages all rows. A request-level error after a
			// valid row must discard it, even when the session remains usable.
			p.queries <- scriptedQuery{rows: 1, keys: 1, reject: true}
			if got, err := coherence.ReconcileEntries(ctx, m, aboveTen(), []string{"1"}); got != nil || err == nil || !strings.Contains(err.Error(), errRejectedQuery.Error()) {
				t.Fatalf("repaired interrupted batch: %v %v", got, err)
			}
		})
	}
}

func exerciseQuery[T any](t *testing.T, ctx context.Context, protocol int32, p *restartProxy, query func(context.Context) iter.Seq2[T, error]) {
	t.Helper()
	check := func(plan scriptedQuery, want int) {
		t.Helper()
		p.queries <- plan
		var terminal error
		n := 0
		for _, err := range query(ctx) {
			if terminal != nil {
				t.Fatal("yield after terminal error")
			}
			if err != nil {
				terminal = err
				continue
			}
			n++
		}
		if n != want || len(p.queries) != 0 {
			t.Fatalf("%+v: got %d rows, want %d, err %v", plan, n, want, terminal)
		}
		switch {
		case plan.reject:
			if terminal == nil || !strings.Contains(terminal.Error(), errRejectedQuery.Error()) {
				t.Fatalf("lost original error: %v", terminal)
			}
		case plan.badRow > 0:
			if terminal == nil {
				t.Fatal("malformed row accepted")
			}
		case terminal != nil:
			t.Fatal(terminal)
		}
	}
	check(scriptedQuery{}, 0)
	check(scriptedQuery{reject: true}, 0)
	check(scriptedQuery{rows: 4, reject: true}, 4)
	check(scriptedQuery{rows: 4, badRow: 2, badKey: 2}, 1)

	for _, earlyBreak := range []bool{true, false} {
		plan := scriptedQuery{rows: 64}
		if protocol == 0 {
			plan.waitForCancel = make(chan struct{})
		}
		p.queries <- plan
		child, cancel := context.WithCancel(ctx)
		defer cancel()
		seq := query(child)
		if len(p.queries) != 1 {
			t.Fatal("eager request")
		}
		next, stop := iter.Pull2(seq)
		defer stop()
		if _, err, ok := next(); !ok || err != nil {
			t.Fatalf("first row: %v, %v", ok, err)
		}
		if earlyBreak {
			stop()
		} else {
			cancel()
		}
		if plan.waitForCancel != nil {
			select {
			case <-plan.waitForCancel:
			case <-ctx.Done():
				t.Fatal("v0 RPC still open")
			}
		}
		// The v1 shared reader must keep making progress before the caller
		// drains the canceled iterator. Old rows cannot reach a new request.
		check(scriptedQuery{rows: 2}, 2)
		if !earlyBreak {
			if _, err, ok := next(); !ok || !errors.Is(err, context.Canceled) {
				t.Fatalf("queued row after cancellation: %v %v", ok, err)
			}
			if _, _, ok := next(); ok {
				t.Fatal("multiple terminal results")
			}
		}
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	p.queries <- scriptedQuery{rows: 1}
	var failures int
	for _, err := range query(canceled) {
		if !errors.Is(err, context.Canceled) {
			t.Fatal("unexpected early cancellation result", err)
		}
		failures++
	}
	if len(p.queries) != 1 || failures != 1 {
		t.Fatal("pre-canceled request was sent or cancellation was lost")
	}
	<-p.queries
}

func exerciseFilteredPages(t *testing.T, ctx context.Context, protocol int32, p *restartProxy, m coherence.NamedMap[string, int32]) {
	t.Helper()
	g := gomega.NewWithT(t)
	keys := func(ctx context.Context, size int) iter.Seq2[[]string, error] {
		return coherence.StreamKeyPages(ctx, m, aboveTen(), size)
	}
	// Retain all pages across yields, including a short final page before a
	// server error. Reusing a backing array would overwrite the earlier keys.
	p.queries <- scriptedQuery{rows: 5, reject: true}
	for _, size := range []int{-1, 0} {
		next, stop := iter.Pull2(keys(ctx, size))
		page, err, ok := next()
		stop()
		if !ok || err == nil || page != nil || len(p.queries) != 1 {
			t.Fatalf("invalid size %d: %v %v", size, page, err)
		}
	}
	seq := keys(ctx, 2)
	g.Expect(p.queries).To(gomega.HaveLen(1))
	var pages [][]string
	var terminal error
	for page, err := range seq {
		g.Expect(terminal).NotTo(gomega.HaveOccurred())
		if err != nil {
			g.Expect(page).To(gomega.BeNil())
			terminal = err
			continue
		}
		pages = append(pages, page)
	}
	g.Expect(pages).To(gomega.Equal([][]string{{"1", "2"}, {"3", "4"}, {"5"}}))
	g.Expect(terminal).To(gomega.MatchError(gomega.ContainSubstring(errRejectedQuery.Error())))

	p.queries <- scriptedQuery{rows: 3, badRow: 3}
	next, stop := iter.Pull2(coherence.StreamValuePages(ctx, m, aboveTen(), 4))
	defer stop()
	values, err, ok := next()
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(ok).To(gomega.BeTrue())
	g.Expect(values).To(gomega.HaveLen(2))
	g.Expect(*values[0]).To(gomega.Equal(int32(12)))
	g.Expect(*values[1]).To(gomega.Equal(int32(12)))
	if _, err, ok = next(); !ok || err == nil {
		t.Fatal("lost decode error")
	}

	for _, early := range []bool{true, false} {
		child, cancel := context.WithCancelCause(ctx)
		plan := scriptedQuery{rows: 64}
		if protocol == 0 {
			plan.waitForCancel = make(chan struct{})
		}
		p.queries <- plan
		cause := errors.New("end page read")
		seen := 0
		for page, err := range coherence.StreamEntryPages(child, m, aboveTen(), 3) {
			seen++
			if seen == 1 {
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(page).To(gomega.HaveLen(3))
				if early {
					break
				}
				cancel(cause)
			} else if seen > 2 || !errors.Is(err, cause) || page != nil {
				t.Fatalf("after cancellation: %v %v", page, err)
			}
		}
		cancel(nil)
		if early && seen != 1 || !early && seen != 2 {
			t.Fatalf("early %t saw %d", early, seen)
		}
		if plan.waitForCancel != nil {
			select {
			case <-plan.waitForCancel:
			case <-ctx.Done():
				t.Fatal("v0 still running")
			}
		}
		p.queries <- scriptedQuery{rows: 2}
		count := 0
		for page, err := range keys(ctx, 2) {
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(page).To(gomega.Equal([]string{"1", "2"}))
			count++
		}
		g.Expect(count).To(gomega.Equal(1))
	}
}
