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

	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type expiryClient struct {
	pb.NamedCacheServiceClient
	batches []*pb.PutAllRequest
	inserts []*pb.PutIfAbsentRequest
	err     error
}

func (c *expiryClient) PutAll(_ context.Context, r *pb.PutAllRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	c.batches = append(c.batches, r)
	return &emptypb.Empty{}, c.err
}

func (c *expiryClient) PutIfAbsent(_ context.Context, r *pb.PutIfAbsentRequest, _ ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	c.inserts = append(c.inserts, r)
	return wrapperspb.Bytes([]byte("\x15\"prior\"")), c.err
}

func TestCacheExpiryWire(t *testing.T) {
	s, _ := newListenerSession(t, "v0", false)
	cache, err := GetNamedCache[int, string](s, "expiry", WithExpiry(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	m, err := GetNamedMap[int, string](s, "expiry-map")
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []NamedMap[int, string]{cache, m} {
		rpc := &expiryClient{}
		h.getBaseClient().client = rpc
		values := map[int]string{1: "alpha", 2: "beta"}
		ctx := t.Context()
		for i, ms := range []int64{0, -1, 1, 1501, integerMaxValue} {
			ttl := time.Duration(ms) * time.Millisecond
			if err := h.PutAllWithExpiry(ctx, values, ttl); err != nil {
				t.Fatal(err)
			}
			prior, err := h.PutIfAbsentWithExpiry(ctx, 1, "new", ttl)
			if err != nil || prior == nil || *prior != "prior" {
				t.Fatal(prior, err)
			}
			if len(rpc.batches) != i+1 || len(rpc.inserts) != i+1 {
				t.Fatal("expected one request each")
			}
			batch, insert := rpc.batches[i], rpc.inserts[i]
			if batch.Cache != h.Name() || insert.Cache != h.Name() || batch.Ttl != ms || insert.Ttl != ms || len(batch.Entry) != 2 {
				t.Fatalf("ttl %d: %v %v", ms, batch, insert)
			}
		}
		rpc.err = errors.New("ambiguous outcome")
		if err := h.PutAllWithExpiry(ctx, values, time.Second); !errors.Is(err, rpc.err) {
			t.Fatal(err)
		}
		if v, err := h.PutIfAbsentWithExpiry(ctx, 1, "new", time.Second); v != nil || !errors.Is(err, rpc.err) {
			t.Fatal(v, err)
		}
		if len(rpc.batches) != 6 || len(rpc.inserts) != 6 {
			t.Fatal("write replayed")
		}
	}
}
