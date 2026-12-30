/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"
	"time"

	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
)

type testCandidate struct {
	Label *string `json:"label"`
	Rank  int32   `json:"rank"`
}

func TestRecordProposal(t *testing.T) {
	label := e.Extract[string]("label")
	rank := e.Extract[int32]("rank")
	predicate := filters.All(filters.Less(label, "\ue000"), filters.NotEqual(label, "skip"), filters.Between(rank, int32(1), int32(3)))
	_, test, err := filters.SplitRecordProposal[testCandidate](predicate, "json")
	if err != nil {
		t.Fatal(err)
	}
	for token, want := range map[string]bool{
		`{"label":"\ud800\udc00","rank":3}`:        true,
		`{"label":"ok","rank":1}`:                  true,
		`{"label":"skip","rank":1}`:                false,
		`{"label":"ok","rank":4}`:                  false,
		`{"label":"ok","rank":2.0}`:                false,
		`{"label":"ok","rank":2,"rank":1}`:         false,
		`{"rank":1}`:                               false,
		`{"label":null,"rank":2}`:                  false,
		`{"@class":"other","label":"ok","rank":1}`: false,
	} {
		if test([]byte("\x15"+token)) != want {
			t.Fatal(token)
		}
	}
	for _, bad := range []filters.Filter{
		filters.Equal(e.Extract[int32]("label"), int32(1)),
		filters.Equal(e.Extract[string]("absent"), "s"),
		filters.Equal(e.Extract[string]("label.toString()"), "s"),
		filters.Equal(e.Extract[int64]("rank"), int64(2)),
		filters.Equal(e.Pof[int32](1), int32(2)),
		filters.Or(filters.Equal(label, "ok"), filters.Equal(e.Key[string](), "k")),
	} {
		if _, _, err := filters.SplitRecordProposal[testCandidate](bad, "json"); err == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
}

func TestPortableProposal(t *testing.T) {
	type row struct{ value any }
	var reg pof.Registry
	if err := pof.Register(&reg, 10001, 0, func(w *pof.Writer, v row) {
		if v.value != nil {
			w.Write(1, v.value)
		}
	}, func(r *pof.Reader) row { return row{} }); err != nil {
		t.Fatal(err)
	}
	serializer := pof.NewSerializer[row](pof.NewCodec(&reg))
	_, test, err := filters.SplitRecordProposal[row](filters.Greater(e.Pof[int64](1), int64(1<<53)), "pof")
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []any{nil, int32(100), int64(1 << 53), int64(1<<53 + 1), "bad"} {
		data, err := serializer.Serialize(row{v})
		if err != nil {
			t.Fatal(err)
		}
		if test(data) != (v == int64(1<<53+1)) {
			t.Fatal(v)
		}
	}
	if _, _, err = filters.SplitRecordProposal[row](filters.Equal(e.Pof[int64](0, 1), int64(1)), "pof"); err == nil {
		t.Fatal("nested field accepted")
	}
}

func TestProposalExpiryPreflight(t *testing.T) {
	c, calls := viewBulkFixture(t)
	c.bc.cacheOpts.DefaultExpiry = time.Minute
	w := &ProposedQueryCache[string, string]{writer: &WritableQueryCache[string, string]{view: c}, guard: c.predicate, accept: func(v string) bool { return v != "excluded" }}
	if ok, err := w.Put(t.Context(), "a", "inside"); ok || !errors.Is(err, ErrGuardedExpiry) {
		t.Fatal(ok, err)
	}
	w.unguarded = true
	if ok, err := w.PutWithExpiry(t.Context(), "a", "inside", -2*time.Millisecond); ok || err == nil {
		t.Fatal(ok, err)
	}
	if _, err := w.PutAll(t.Context(), []Entry[string, string]{{Key: "a", Value: "valid"}, {Key: "b", Value: "excluded"}}); !errors.Is(err, ErrViewProposal) {
		t.Fatal(err)
	}
	select {
	case <-calls:
		t.Fatal("dispatch before validation")
	default:
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := runListenerOp(func() error { _, err := w.Put(ctx, "a", "yes"); return err })
	call := receiveListener(t, calls)
	var req pb.PutRequest
	if err := call.payload.UnmarshalTo(&req); err != nil || req.GetTtl() != 60000 || string(req.Value) != "\x15\"yes\"" {
		t.Fatal(req.String(), err)
	}
	cancel()
	if err := receiveListener(t, done); !errors.Is(err, context.Canceled) || c.Status().State != ViewRecovering {
		t.Fatal(err, c.Status())
	}
	call.send(t, "ack")
	select {
	case <-calls:
		t.Fatal("unexpected retry or expiry mutation")
	default:
	}
}
