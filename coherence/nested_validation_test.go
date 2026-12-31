/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestNestedValidation(t *testing.T) {
	type optionalFilter struct{ filters.Filter }
	type optionalProcessor struct{ processors.Processor }
	var f *optionalFilter
	var p *optionalProcessor
	m := invalidateTestMap(t, NearCacheOptions{HighUnits: 4})
	bc := m.getBaseClient()
	bc.nearCache.Put(0, "resident")
	// An accidental RPC panics immediately on the embedded nil client.
	bc.client = &nearTestClient{}
	ctx := t.Context()
	for i, proc := range []processors.Processor{
		nil, p, processors.Nop().When(nil), processors.Nop().When(f),
		processors.Conditional(filters.Always(), nil), processors.Conditional(filters.Always(), p),
		processors.ConditionalPut(nil, 0), processors.ConditionalPutReturning(f, 0),
		processors.ConditionalRemove(filters.Not(f)),
		processors.ConditionalPutAll(filters.And(nil, filters.Always()), map[int]string{0: "bad"}),
		processors.Nop().AndThen(p), processors.Nop().AndThen(processors.Nop()).AndThen(nil),
		processors.Priority(0, 0, 0, p), processors.Priority(0, 0, 0, processors.Nop().When(filters.Any(f))),
	} {
		if _, err := Invoke[int, string, any](ctx, m, 0, proc); err == nil {
			t.Errorf("case %d: unary accepted", i)
		}
		if err := InvokeAllKeysBlind(ctx, m, []int{0}, proc); err == nil {
			t.Errorf("case %d: keys accepted", i)
		}
		if err := InvokeAllFilterBlind(ctx, m, filters.Always(), proc); err == nil {
			t.Errorf("case %d: filter accepted", i)
		}
	}
	for _, predicate := range []filters.Filter{filters.Not(nil), filters.Any(filters.Always(), f), filters.And(nil, filters.Always())} {
		if err := InvokeAllFilterBlind(ctx, m, predicate, processors.Nop()); err == nil {
			t.Error("incomplete filter accepted")
		}
	}
	if bc.nearCache.Get(0) == nil {
		t.Fatal("invalid invocation evicted resident")
	}
}

type optionalComparatorClient struct {
	pb.NamedCacheServiceClient
	comparator []byte
}

func (c *optionalComparatorClient) AddIndex(_ context.Context, r *pb.AddIndexRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	c.comparator = r.Comparator
	return &emptypb.Empty{}, nil
}

func TestOptionalIndexComparator(t *testing.T) {
	s, _ := newListenerSession(t, "v0", false)
	m, err := GetNamedMap[int, string](s, "index")
	if err != nil {
		t.Fatal(err)
	}
	rpc := &optionalComparatorClient{}
	m.getBaseClient().client = rpc
	if err = AddIndex(t.Context(), m, extractors.Identity[string](), true); err != nil {
		t.Fatal(err)
	}
	if string(rpc.comparator) != "\x15null" {
		t.Fatalf("unexpected JSON comparator %x", rpc.comparator)
	}
}
