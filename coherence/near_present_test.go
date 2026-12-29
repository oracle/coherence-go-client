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

func presentTestMap(t *testing.T, options NearCacheOptions) (NamedMap[int, string], *nearTestClient, <-chan listenerCall) {
	t.Helper()
	s, calls := newListenerSession(t, "v0", false)
	m, err := GetNamedMap[int, string](s, "present", WithNearCache(&options))
	if err != nil {
		t.Fatal(err)
	}
	bc := m.getBaseClient()
	rpc := &nearTestClient{NamedCacheServiceClient: bc.client, gets: make(chan chan *pb.OptionalValue), bulk: make(chan *nearTestRows)}
	bc.client = rpc
	return m, rpc, calls
}

func presentCall(t *testing.T, calls <-chan listenerCall, subscribe bool) listenerCall {
	t.Helper()
	call := receiveListener(t, calls)
	if call.subscribe != subscribe || call.filterID != 0 || !call.lite {
		t.Fatalf("want key lite subscribe=%t, got %+v", subscribe, call)
	}
	return call
}

func presentGet(t *testing.T, m NamedMap[int, string], key int) <-chan error {
	t.Helper()
	ctx := t.Context()
	return runListenerOp(func() error {
		v, err := m.Get(ctx, key)
		if err == nil && (v == nil || *v != "one") {
			return errors.New("wrong value")
		}
		return err
	})
}

func TestPresentAdmissionAndEviction(t *testing.T) {
	for _, strategy := range []InvalidationStrategyType{ListenPresent, ListenAuto} {
		t.Run(getInvalidationStrategyString(strategy), func(t *testing.T) {
			if ensureNearCacheOptions(&NearCacheOptions{InvalidationStrategy: strategy, TTL: time.Minute}) == nil {
				t.Fatal("unbounded present registrations")
			}
			m, rpc, calls := presentTestMap(t, NearCacheOptions{HighUnits: 1, InvalidationStrategy: strategy})
			reply := &pb.OptionalValue{Present: true, Value: []byte("\x15\"one\"")}
			get := presentGet(t, m, 0)
			first := presentCall(t, calls, true)
			select {
			case <-rpc.gets:
				t.Fatal("read preceded ACK")
			default:
			}
			first.send(t, "ack")
			stale := receiveListener(t, rpc.gets)
			first.send(t, "insert during fill")
			remove := presentCall(t, calls, false)
			stale <- reply
			requireListenerSuccess(t, get)
			if m.GetNearCacheStats().Size() != 0 {
				t.Fatal("stale fill admitted")
			}
			get = presentGet(t, m, 0)
			remove.send(t, "ack")
			presentCall(t, calls, true).send(t, "ack")
			receiveListener(t, rpc.gets) <- reply
			requireListenerSuccess(t, get)
			requireListenerSuccess(t, presentGet(t, m, 0))
			if m.GetNearCacheStats().GetCacheHits() != 1 {
				t.Fatal("no hit")
			}
			get = presentGet(t, m, 1)
			presentCall(t, calls, true).send(t, "ack")
			receiveListener(t, rpc.gets) <- reply
			requireListenerSuccess(t, get)
			presentCall(t, calls, false).send(t, "ack") // LRU removal
			requireListenerSuccess(t, presentGet(t, m, 1))
			m.getBaseClient().nearCache.Clear()
			presentCall(t, calls, false).send(t, "ack")
			noNearFills(t, m)
		})
	}
}

func TestPresentRejectedAndMissing(t *testing.T) {
	m, rpc, calls := presentTestMap(t, NearCacheOptions{HighUnits: 3, InvalidationStrategy: ListenPresent})
	get := presentGet(t, m, 0)
	presentCall(t, calls, true).send(t, "reject")
	if err := receiveListener(t, get); err == nil {
		t.Fatal("accepted rejected subscription")
	}
	noNearFills(t, m)
	done := runListenerOp(func() error {
		v, err := m.Get(t.Context(), 0)
		if v != nil {
			return errors.New("missing key returned a value")
		}
		return err
	})
	presentCall(t, calls, true).send(t, "ack")
	receiveListener(t, rpc.gets) <- &pb.OptionalValue{}
	requireListenerSuccess(t, done)
	presentCall(t, calls, false).send(t, "ack")
	noNearFills(t, m)
}

func TestPresentReaderLifetime(t *testing.T) {
	opt := NearCacheOptions{HighUnits: 2, InvalidationStrategy: ListenPresent}
	m, rpc, calls := presentTestMap(t, opt)
	r, err := NewNearReader(t.Context(), m, opt)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a := readerGet(ctx, r, 0, "", "one")
	add := presentCall(t, calls, true)
	b := readerGet(t.Context(), r, 0, "", "one")
	joinedReader(t, r)
	cancel()
	if !errors.Is(receiveListener(t, a), context.Canceled) {
		t.Fatal("owner cancel missed")
	}
	add.send(t, "ack")
	reply := &pb.OptionalValue{Present: true, Value: []byte("\x15\"one\"")}
	receiveListener(t, rpc.gets) <- reply
	requireListenerSuccess(t, b)
	// A second local resident shares the wire route.
	get := presentGet(t, m, 0)
	receiveListener(t, rpc.gets) <- reply
	requireListenerSuccess(t, get)
	r.Close()
	requireListenerSuccess(t, presentGet(t, m, 0))
	add.send(t, "insert")
	presentCall(t, calls, false).send(t, "ack")
	if m.GetNearCacheStats().Size() != 0 {
		t.Fatal("shared event missed")
	}
}

func TestPresentExpiry(t *testing.T) {
	m, rpc, calls := presentTestMap(t, NearCacheOptions{HighUnitsMemory: 128, TTL: 300 * time.Millisecond, InvalidationStrategy: ListenPresent})
	get := presentGet(t, m, 0)
	presentCall(t, calls, true).send(t, "ack")
	receiveListener(t, rpc.gets) <- &pb.OptionalValue{Present: true, Value: []byte("\x15\"one\"")}
	requireListenerSuccess(t, get)
	// No subsequent read or stats access to drive lazy expiry.
	presentCall(t, calls, false).send(t, "ack")
	if m.GetNearCacheStats().Size() != 0 {
		t.Fatal("expired value retained")
	}
}

func TestPresentMalformedKey(t *testing.T) {
	m, rpc, calls := presentTestMap(t, NearCacheOptions{HighUnits: 2, InvalidationStrategy: ListenPresent})
	get := presentGet(t, m, 0)
	presentCall(t, calls, true).send(t, "ack")
	receiveListener(t, rpc.gets) <- &pb.OptionalValue{Present: true, Value: []byte("\x15\"one\"")}
	requireListenerSuccess(t, get)
	bad := []byte("\x15{")
	m.getBaseClient().dispatchMapEvent(&mapEvent[int, string]{source: m, keyBytes: &bad, eventType: EntryUpdated}, nil)
	presentCall(t, calls, false).send(t, "ack")
	if m.GetNearCacheStats().Size() != 0 {
		t.Fatal("bad event left a hit")
	}
}

func TestPresentPartialBatch(t *testing.T) {
	m, rpc, calls := presentTestMap(t, NearCacheOptions{HighUnits: 2, InvalidationStrategy: ListenPresent})
	rows := m.GetAll(t.Context(), []int{0, 1})
	presentCall(t, calls, true).send(t, "ack")
	presentCall(t, calls, true).send(t, "ack")
	response := receiveListener(t, rpc.bulk)
	response.rows <- &pb.Entry{Key: response.keys[0], Value: []byte("\x15\"one\"")}
	response.rows <- nil
	if row := receiveListener(t, rows); row.Err != nil || row.Value != "one" {
		t.Fatalf("missing success: %+v", row)
	}
	if row := receiveListener(t, rows); row.Err == nil {
		t.Fatal("missing terminal failure")
	}
	for range 2 {
		presentCall(t, calls, false).send(t, "ack")
	}
	noNearFills(t, m)
	if m.GetNearCacheStats().Size() != 0 {
		t.Fatal("admitted partial batch")
	}
}
