/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
)

func TestVerifiedExpiryConfiguration(t *testing.T) {
	id := strings.Repeat("ab", 32)
	for _, entries := range [][]VerifiedV1Expiry{
		nil, {{Bulk: true}}, {{ProxyMemberUUID: id}},
		{{ProxyMemberUUID: id[2:], Conditional: true}},
		{{ProxyMemberUUID: id + "00", Bulk: true}},
		{{ProxyMemberUUID: strings.Repeat("00", 32), Bulk: true}},
		{{ProxyMemberUUID: strings.Repeat("xx", 32), Conditional: true}},
		{{ProxyMemberUUID: id, Bulk: true}, {ProxyMemberUUID: strings.ToUpper(id), Conditional: true}},
	} {
		if s, err := configuredSession(t.Context(), WithVerifiedV1Expiry(entries...)); err == nil || s != nil || !strings.Contains(err.Error(), "WithVerifiedV1Expiry") {
			t.Fatalf("accepted invalid policy %v: %v", entries, err)
		}
	}
	options := &SessionOptions{}
	entries := []VerifiedV1Expiry{{ProxyMemberUUID: strings.ToUpper(id), Bulk: true}}
	opt := WithVerifiedV1Expiry(entries...)
	entries[0].Conditional = true
	opt(options)
	for _, raw := range [][]byte{nil, make([]byte, 32), bytes.Repeat([]byte{0xab}, 31), bytes.Repeat([]byte{0xab}, 33), bytes.Repeat([]byte{0xab}, 32)} {
		info := options.cacheInfo(&pb.InitResponse{ProtocolVersion: 1, ProxyMemberUuid: raw})
		if info.ConditionalExpiry || info.BulkExpiry != (info.ProxyMemberUUID == id) {
			t.Fatalf("unexpected policy %+v", info)
		}
	}
}

func expiryInit(id byte) *pb.InitResponse {
	return &pb.InitResponse{ProtocolVersion: 1, Version: "27.01", ProxyMemberId: 2, ProxyMemberUuid: bytes.Repeat([]byte{id}, 32)}
}

func TestVerifiedExpiryWire(t *testing.T) {
	opts := WithVerifiedV1Expiry(VerifiedV1Expiry{ProxyMemberUUID: strings.Repeat("ef", 32), Bulk: true, Conditional: true})
	s, calls := scriptedSession(t, "v1", false, func() *pb.InitResponse { return expiryInit(0xef) }, opts)
	cache, err := GetNamedCache[int, string](s, "ttl", WithExpiry(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	values := map[int]string{1: "one", 2: "two"}
	for _, ms := range []int64{0, -1, 1, 1501, integerMaxValue} {
		ttl := time.Duration(ms) * time.Millisecond
		batch := runListenerOp(func() error {
			if ms == 0 {
				return cache.PutAll(ctx, values)
			}
			return cache.PutAllWithExpiry(ctx, values, ttl)
		})
		call := receiveListener(t, calls)
		var putAll pb.PutAllRequest
		if call.request != pb.NamedCacheRequestType_PutAll || call.payload.UnmarshalTo(&putAll) != nil || putAll.Ttl == nil || putAll.GetTtl() != ms || len(putAll.Entries) != 2 {
			t.Fatalf("batch ttl %d: %v", ms, &putAll)
		}
		call.send(t, "ack")
		requireListenerSuccess(t, batch)
		insert := runListenerOp(func() error {
			var previous *string
			var err error
			if ms == 0 {
				previous, err = cache.PutIfAbsent(ctx, 1, "new")
			} else {
				previous, err = cache.PutIfAbsentWithExpiry(ctx, 1, "new", ttl)
			}
			if err == nil && (previous == nil || *previous != "prior") {
				return errors.New("missing previous value")
			}
			return err
		})
		call = receiveListener(t, calls)
		var put pb.PutRequest
		if call.request != pb.NamedCacheRequestType_PutIfAbsent || call.payload.UnmarshalTo(&put) != nil || put.Ttl == nil || put.GetTtl() != ms {
			t.Fatalf("conditional ttl %d: %v", ms, &put)
		}
		call.send(t, "prior-value", "ack")
		requireListenerSuccess(t, insert)
	}
	for _, ttl := range []time.Duration{time.Nanosecond, -time.Second, 1500 * time.Microsecond, (integerMaxValue + 1) * time.Millisecond} {
		if err := cache.PutAllWithExpiry(ctx, values, ttl); err == nil || !strings.Contains(err.Error(), "whole milliseconds") {
			t.Fatal(ttl, err)
		}
		if _, err := cache.PutIfAbsentWithExpiry(ctx, 1, "x", ttl); err == nil || !strings.Contains(err.Error(), "whole milliseconds") {
			t.Fatal(ttl, err)
		}
	}
	failed := runListenerOp(func() error {
		prior, err := cache.PutIfAbsentWithExpiry(ctx, 1, "new", time.Second)
		if prior != nil {
			return errors.New("retained provisional value")
		}
		return err
	})
	receiveListener(t, calls).send(t, "prior-value", "reject")
	if err := receiveListener(t, failed); err == nil || err.Error() != "error: rejected" {
		t.Fatal(err)
	}
	checkNoPendingRequests(t, s)
	s.Close()
	if _, err := s.GetCacheServiceInfo(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

type heldExpiryValue struct{ wait func() }

func (v heldExpiryValue) MarshalJSON() ([]byte, error) {
	v.wait()
	return []byte("42"), nil
}

func TestVerifiedExpiryReconnect(t *testing.T) {
	var current atomic.Uint32
	current.Store(1)
	bulk, conditional := strings.Repeat("01", 32), strings.Repeat("02", 32)
	s, calls := scriptedSession(t, "v1", false, func() *pb.InitResponse { return expiryInit(byte(current.Load())) },
		WithVerifiedV1Expiry(VerifiedV1Expiry{ProxyMemberUUID: bulk, Bulk: true}, VerifiedV1Expiry{ProxyMemberUUID: conditional, Conditional: true}))
	cache, err := GetNamedMap[int, any](s, "guard")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	assertInfo := func(id string) {
		t.Helper()
		info, err := s.GetCacheServiceInfo()
		if err != nil || info.ServerVersion != "27.01" || info.ProxyMemberUUID != id || info.BulkExpiry != (id == bulk) || info.ConditionalExpiry != (id == conditional) {
			t.Fatalf("unexpected proxy info %+v: %v", info, err)
		}
	}
	move := func(id uint32) {
		current.Store(id)
		loseListeners(t, &s.cacheRecovery)
		settled(t, &s.cacheRecovery)
	}
	assertInfo(bulk)
	m := s.v1StreamManagerCache
	stale, err := m.newPutAllRequest("guard", nil, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	unexpected := heldExpiryValue{wait: func() { t.Fatal("serialized an unauthorized operation") }}
	if _, err := cache.PutIfAbsentWithExpiry(ctx, 1, unexpected, ExpiryNever); !errors.Is(err, ErrConditionalExpiryUnsupported) {
		t.Fatal(err)
	}
	// Change proxies after preflight, during serialization. Even the version
	// and numeric member ID stay the same on the replacement.
	if err := cache.PutAllWithExpiry(ctx, map[int]any{1: heldExpiryValue{wait: func() { move(2) }}}, time.Second); !errors.Is(err, ErrBulkExpiryUnsupported) {
		t.Fatal(err)
	}
	assertInfo(conditional)
	if _, err = m.submitRequest(ctx, stale, pb.NamedCacheRequestType_PutAll); !errors.Is(err, ErrListenerUnavailable) {
		t.Fatal(err)
	}
	if _, err = cache.PutIfAbsentWithExpiry(ctx, 1, heldExpiryValue{wait: func() { move(3) }}, ExpiryNever); !errors.Is(err, ErrConditionalExpiryUnsupported) {
		t.Fatal(err)
	}
	assertInfo(strings.Repeat("03", 32))
	if err := cache.PutAllWithExpiry(ctx, map[int]any{1: unexpected}, time.Millisecond); !errors.Is(err, ErrBulkExpiryUnsupported) {
		t.Fatal(err)
	}
	// Ordinary writes still work on an unlisted member. This also proves
	// no rejected mutation appeared earlier on the wire.
	done := runListenerOp(func() error { return cache.PutAllWithExpiry(ctx, map[int]any{1: 42}, 0) })
	call := receiveListener(t, calls)
	var batch pb.PutAllRequest
	if call.request != pb.NamedCacheRequestType_PutAll || call.payload.UnmarshalTo(&batch) != nil || batch.GetTtl() != 0 {
		t.Fatal(call)
	}
	call.send(t, "ack")
	requireListenerSuccess(t, done)
}
