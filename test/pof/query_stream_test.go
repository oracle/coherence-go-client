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
