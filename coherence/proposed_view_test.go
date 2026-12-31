/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestProposalScope(t *testing.T) {
	id := extractors.Identity[string]()
	_, accept, err := filters.SplitProposal[string](filters.And(filters.Equal(extractors.Key[string](), "tenant"), filters.BetweenWithBounds(id, "a", "\ue000", false, false)))
	if err != nil {
		t.Fatal(err)
	}
	for value, want := range map[string]bool{"a": false, "b": true, "\U00010000": true, "\ue000": false, "\xff": false} {
		if accept(value) != want {
			t.Fatalf("unexpected admission of %q", value)
		}
	}
	for _, f := range []filters.Filter{filters.Equal(extractors.Extract[string]("owner"), "foo"), filters.Equal(extractors.Identity[int32](), int32(7)), filters.Present(), filters.Equal(id, "\xff"), filters.Or(filters.Equal(extractors.Key[string](), "tenant"), filters.Equal(id, "x"))} {
		if _, _, err := filters.SplitProposal[string](f); err == nil {
			t.Fatalf("accepted %T", f)
		}
	}
}

func TestProposalFailure(t *testing.T) {
	c, calls := viewBulkFixture(t)
	w := &ProposedQueryCache[string, string]{writer: &WritableQueryCache[string, string]{view: c}, guard: c.predicate, accept: func(v string) bool { return v != "bad" }}
	if ok, err := w.Put(t.Context(), "a", "bad"); ok || !errors.Is(err, ErrViewProposal) {
		t.Fatal(ok, err)
	}
	rows := []Entry[string, string]{{Key: "a", Value: "one"}, {Key: "b", Value: "bad"}}
	if out, err := w.PutAll(t.Context(), rows); !errors.Is(err, ErrViewProposal) || out != nil {
		t.Fatal(out, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if ok, err := w.Put(ctx, "a", "one"); ok || !errors.Is(err, context.Canceled) {
		t.Fatal(ok, err)
	}
	select {
	case <-calls:
		t.Fatal("dispatched a rejected request")
	default:
	}
	rows[1].Value = "two"
	done := make(chan error, 1)
	var confirmed []bool
	go func() { var err error; confirmed, err = w.PutAll(t.Context(), rows); done <- err }()
	first := receiveListener(t, calls)
	if err := first.row([]byte("\x15\"a\""), []byte("\x15[true,null]")); err != nil {
		t.Fatal(err)
	}
	first.send(t, "ack")
	second := receiveListener(t, calls)
	second.send(t, "reject")
	if err := receiveListener(t, done); err == nil || !slices.Equal(confirmed, []bool{true}) || c.Status().State != ViewRecovering {
		t.Fatal(err, confirmed, c.Status())
	}
	select {
	case <-calls:
		t.Fatal("unexpected replay")
	default:
	}
}

func TestProposalAlternatives(t *testing.T) {
	id := extractors.Identity[string]()
	allowed := []string{"one", "two"}
	in := filters.In(id, allowed)
	_, accept, err := filters.SplitProposal[string](filters.Any(in, filters.Equal(id, "three")))
	if err != nil {
		t.Fatal(err)
	}
	allowed[0] = "else"
	if !accept("one") || !accept("two") || !accept("three") || accept("else") {
		t.Fatal("unstable proposal set")
	}
	for _, p := range []filters.Filter{filters.In(id, []string{}), filters.In(id, []string{"\xff"}), filters.In(extractors.Extract[string]("owner"), allowed), filters.Or(in, filters.Equal(extractors.Key[string](), "one"))} {
		if _, _, err = filters.SplitProposal[string](p); err == nil {
			t.Fatalf("accepted %T", p)
		}
	}
}

func TestNullableViewUnavailable(t *testing.T) {
	view, _ := viewBulkFixture(t)
	view.status.State = ViewRecovering
	if v, ok, err := view.Lookup("k"); ok || v != nil || !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(v, ok, err)
	}
	if snapshot, err := view.NullableSnapshot(); snapshot != nil || !errors.Is(err, ErrViewUnavailable) {
		t.Fatal(snapshot, err)
	}
}
