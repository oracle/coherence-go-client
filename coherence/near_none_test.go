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
)

func TestListenNone(t *testing.T) {
	for _, version := range []string{"v0", "v1"} {
		t.Run(version, func(t *testing.T) {
			s, calls := newListenerSession(t, version, false)
			m, err := GetNamedMap[int, string](s, "immutable")
			if err != nil {
				t.Fatal(err)
			}
			cfg := NearCacheOptions{HighUnits: 2, TTL: time.Minute, InvalidationStrategy: ListenNone}
			if err := ensureNearCacheOptions(&cfg); err == nil {
				t.Fatal("handle accepted ListenNone")
			}
			for _, invalid := range []NearCacheOptions{{HighUnits: 1}, {TTL: time.Second}, {HighUnits: 1, TTL: -time.Second}, {HighUnits: 1, TTL: time.Millisecond}} {
				invalid.InvalidationStrategy = ListenNone
				if _, err := NewNearReader(t.Context(), m, invalid); err == nil {
					t.Fatal("accepted", invalid)
				}
			}
			r, err := NewNearReader(t.Context(), m, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if r.detach != nil || r.client.nearCache.present != nil {
				t.Fatal("unexpected entry listener")
			}
			r.Close()
			r.Close()
			select {
			case <-calls:
				t.Fatal("unexpected subscription change")
			default:
			}
		})
	}
}

func TestListenNoneFills(t *testing.T) {
	m, rpc, _ := nearTestMap(t)
	ctx := t.Context()
	r, err := NewNearReader(ctx, m, NearCacheOptions{TTL: time.Minute, HighUnits: 1, InvalidationStrategy: ListenNone})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	cache := r.client.nearCache
	// Move a held reservation's deadline into the past under the cache lock.
	// It can still satisfy its original caller but cannot warm or accept a join.
	expire := func() {
		cache.Lock()
		defer cache.Unlock()
		cache.fills[0].expiresAt = time.Now().Add(-time.Second)
	}
	old := readerGet(ctx, r, 0, "", "old")
	held := receiveListener(t, rpc.gets)
	expire()
	fresh := readerGet(ctx, r, 0, "", "fresh")
	next := receiveListener(t, rpc.gets)
	cache.Lock()
	expires := cache.fills[0].expiresAt
	cache.Unlock()
	next <- &pb.OptionalValue{Present: true, Value: nearRow(0, "fresh").Value}
	requireListenerSuccess(t, fresh)
	held <- &pb.OptionalValue{Present: true, Value: nearRow(0, "old").Value}
	requireListenerSuccess(t, old)
	cache.Lock()
	entry := cache.data[0]
	cache.Unlock()
	if entry == nil || entry.expiresAt != expires {
		t.Fatal("expiry extended or fill replaced")
	}
	requireListenerSuccess(t, readerGet(ctx, r, 0, "", "fresh"))
	m.getBaseClient().listenerGap()
	if r.Stats().Size() != 0 {
		t.Fatal("retained rows during recovery")
	}
	m.getBaseClient().listenerReady()
	late := readerGet(ctx, r, 0, "", "late")
	reply := receiveListener(t, rpc.gets)
	expire()
	reply <- &pb.OptionalValue{Present: true, Value: nearRow(0, "late").Value}
	requireListenerSuccess(t, late)
	if r.Stats().Size() != 0 {
		t.Fatal("expired fill admitted")
	}
	stopped, cancel := context.WithCancel(ctx)
	pending := readerGet(stopped, r, 0, "", "")
	_ = receiveListener(t, rpc.gets)
	cancel()
	if !errors.Is(receiveListener(t, pending), context.Canceled) {
		t.Fatal("expected cancellation")
	}
	pending = readerGet(ctx, r, 2, "", "")
	_ = receiveListener(t, rpc.gets)
	r.Close()
	if !errors.Is(receiveListener(t, pending), ErrNearReaderClosed) {
		t.Fatal("close did not stop read")
	}
}
