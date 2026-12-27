/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"testing"

	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
)

func nearValueMap[V any](t testing.TB, mode InvalidationStrategyType) NamedMap[int, V] {
	t.Helper()
	s, calls := newListenerSession(t, "v0", false)
	var m NamedMap[int, V]
	done := runListenerOp(func() error {
		var err error
		m, err = GetNamedMap[int, V](s, "values", WithNearCache(&NearCacheOptions{HighUnits: 512, InvalidationStrategy: mode}))
		return err
	})
	receiveListener(t, calls).send(t, "ack")
	requireListenerSuccess(t, done)
	return m
}

type nearProfileClient struct {
	pb.NamedCacheServiceClient
	reply *pb.OptionalValue
	calls int
}

func (c *nearProfileClient) Get(context.Context, *pb.GetRequest, ...grpc.CallOption) (*pb.OptionalValue, error) {
	c.calls++
	return c.reply, nil
}

// Complement TestNearCacheExpiry1's insertion workload with one cold Get
// followed by nine hot reads. Count actual calls at the client RPC boundary
// without including network latency in the allocation comparison.
func BenchmarkNearReads(b *testing.B) {
	for name, mode := range map[string]*InvalidationStrategyType{"off": nil, "update": new(ListenAll), "invalidate": new(ListenAllInvalidate)} {
		b.Run(name+"/string", func(b *testing.B) { benchmarkNearReads[string](b, mode, "\"value-1000\"") })
		b.Run(name+"/nested", func(b *testing.B) { benchmarkNearReads[map[string][]int](b, mode, "{\"scores\":[10,20,30]}") })
	}
}

func benchmarkNearReads[V any](b *testing.B, mode *InvalidationStrategyType, payload string) {
	var m NamedMap[int, V]
	if mode == nil {
		session, _ := newListenerSession(b, "v0", false)
		uncached, err := GetNamedMap[int, V](session, "uncached")
		if err != nil {
			b.Fatal(err)
		}
		m = uncached
	} else {
		m = nearValueMap[V](b, *mode)
	}
	bc := m.getBaseClient()
	rpc := &nearProfileClient{NamedCacheServiceClient: bc.client, reply: &pb.OptionalValue{Present: true, Value: []byte("\x15" + payload)}}
	bc.client = rpc
	ctx := b.Context()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if v, err := m.Get(ctx, i/10); err != nil || v == nil {
			b.Fatalf("Get: %v, %v", v, err)
		}
	}
	b.ReportMetric(float64(rpc.calls), "RPCs")
	if mode != nil {
		b.ReportMetric(100*float64(m.GetNearCacheStats().GetCacheHits())/float64(b.N), "hit%")
	}
}
