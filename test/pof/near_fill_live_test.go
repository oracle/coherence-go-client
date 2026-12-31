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
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// Withhold a real server reply until a peer mutation has been observed.
// Legacy Gets and bulk EOFs use their own RPC. v1 must keep forwarding
// listener events on the same stream while a Complete is held.
type nearBarrier struct {
	gapRelay
	next   chan chan func() error
	event  chan chan func() error
	writes atomic.Bool
}

type nearStream struct {
	grpc.ServerStream
	barrier *nearBarrier
	send    sync.Mutex
	method  string
}

func (b *nearBarrier) serve(service any, down grpc.ServerStream) error {
	method, _ := grpc.MethodFromServerStream(down)
	stream := &nearStream{ServerStream: down, barrier: b, method: method}
	err := b.forward(service, stream)
	if err == nil && method == v0.NamedCacheService_GetAll_FullMethodName {
		return stream.hold(nil, b.next)
	}
	return err
}

func (s *nearStream) SendMsg(msg any) error {
	switch s.method {
	case v0.NamedCacheService_Get_FullMethodName:
		return s.hold(msg, s.barrier.next)
	case v0.NamedCacheService_Put_FullMethodName, v0.NamedCacheService_PutAll_FullMethodName, v0.NamedCacheService_ReplaceMapping_FullMethodName:
		if s.barrier.writes.Load() {
			return s.hold(msg, s.barrier.next)
		}
	case v0.NamedCacheService_Events_FullMethodName:
		if s.barrier.event != nil {
			resp := new(v0.MapListenerResponse)
			if err := proto.Unmarshal(msg.(proto.Message).ProtoReflect().GetUnknown(), resp); err != nil {
				return err
			}
			if resp.GetEvent() != nil {
				return s.hold(msg, s.barrier.event)
			}
		}
	case v1.ProxyService_SubChannel_FullMethodName:
		resp := new(v1.ProxyResponse)
		if err := proto.Unmarshal(msg.(proto.Message).ProtoReflect().GetUnknown(), resp); err != nil {
			return err
		}
		if resp.GetId() == 0 && resp.GetMessage() != nil && s.barrier.event != nil {
			return s.hold(msg, s.barrier.event)
		}
		if resp.GetComplete() != nil {
			return s.hold(msg, s.barrier.next)
		}
	}
	return s.forward(msg)
}

func (s *nearStream) forward(msg any) error {
	s.send.Lock()
	defer s.send.Unlock()
	return s.ServerStream.SendMsg(msg)
}

func (s *nearStream) hold(msg any, next chan chan func() error) error {
	select {
	case held := <-next:
		if s.method == v1.ProxyService_SubChannel_FullMethodName {
			held <- func() error { return s.forward(msg) }
			return nil
		}
		resume := make(chan struct{})
		held <- func() error { close(resume); return nil }
		select {
		case <-resume:
		case <-s.Context().Done():
			return s.Context().Err()
		}
	default:
	}
	if msg == nil {
		return nil
	}
	return s.forward(msg)
}

func TestLiveNearFill(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the isolated storage and proxy fixture")
	}
	for _, store := range []string{"pof", "java"} {
		for _, kind := range []string{"map", "cache"} {
			t.Run(store+"/"+kind, func(t *testing.T) { liveNearFill(t, address, store, kind, "json", coherence.ListenAll) })
			t.Run("pof-refresh/"+store+"/"+kind, func(t *testing.T) { liveNearFill(t, address, store, kind, "pof", coherence.ListenAll) })
			t.Run("pof-invalidate/"+store+"/"+kind, func(t *testing.T) { liveNearFill(t, address, store, kind, "pof", coherence.ListenAllInvalidate) })
		}
	}
}

func nearSessions[V any](t *testing.T, address, store, kind, format string, strategy coherence.InvalidationStrategyType) (context.Context, *nearBarrier, *coherence.Session, coherence.NamedMap[string, V], coherence.NamedCache[string, V]) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	t.Cleanup(cancel)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	t.Cleanup(func() { _ = conn.Close() })
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	barrier := &nearBarrier{gapRelay: gapRelay{conn: conn}, next: make(chan chan func() error, 1)}
	if strategy == coherence.ListenAllInvalidate {
		barrier.event = make(chan chan func() error, 1)
	}
	server := grpc.NewServer(grpc.UnknownServiceHandler(barrier.serve))
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(l) }()
	open := func(addr string) *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat(format))
		check(err)
		checkNegotiated(t, s, format)
		return s
	}
	reader, peer := open(l.Addr().String()), open(address)
	t.Cleanup(peer.Close)
	t.Cleanup(reader.Close)
	name := store + "-near-" + uuid.NewString()
	writer, err := coherence.GetNamedCache[string, V](peer, name)
	check(err)
	opt := coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 32, InvalidationStrategy: strategy})
	var cache coherence.NamedMap[string, V]
	if kind == "map" {
		cache, err = coherence.GetNamedMap[string, V](reader, name, opt)
	} else {
		cache, err = coherence.GetNamedCache[string, V](reader, name, opt)
	}
	check(err)
	return ctx, barrier, reader, cache, writer
}

func liveNearFill(t *testing.T, address, store, kind, format string, mode coherence.InvalidationStrategyType) {
	ctx, barrier, _, cache, writer := nearSessions[int32](t, address, store, kind, format, mode)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	events := make(chan string, 32)
	listener := coherence.NewMapListener[string, int32]().OnAny(func(e coherence.MapEvent[string, int32]) {
		k, err := e.Key()
		if err != nil || k == nil {
			events <- "invalid"
			return
		}
		events <- fmt.Sprintf("%s:%s", *k, e.Type())
	})
	check(cache.AddListener(ctx, listener))
	truncated := make(chan struct{}, 1)
	cache.AddLifecycleListener(coherence.NewMapLifecycleListener[string, int32]().OnTruncated(func(coherence.MapLifecycleEvent[string, int32]) { truncated <- struct{}{} }))
	expect := func(key string, kind coherence.MapEventType) {
		t.Helper()
		select {
		case event := <-events:
			if event != fmt.Sprintf("%s:%s", key, kind) {
				t.Fatalf("unexpected event %s, wanted %s %s", event, key, kind)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("missing event", key, kind)
		}
	}
	put := func(key string, value int32) {
		t.Helper()
		old, err := writer.Put(ctx, key, value)
		check(err)
		if old == nil {
			expect(key, coherence.EntryInserted)
		} else {
			expect(key, coherence.EntryUpdated)
		}
	}
	remove := func(key string) {
		t.Helper()
		_, err := writer.Remove(ctx, key)
		check(err)
		expect(key, coherence.EntryDeleted)
	}
	get := func(key string, want int32) {
		t.Helper()
		v, err := cache.GetOrDefault(ctx, key, -1)
		check(err)
		if v == nil {
			t.Fatalf("GetOrDefault(%q) got nil", key)
		}
		if *v != want {
			t.Fatalf("GetOrDefault(%q) got %d, want %d", key, *v, want)
		}
	}
	hold := func() <-chan func() error {
		held := make(chan func() error, 1)
		barrier.next <- held
		return held
	}
	wait := func(held <-chan func() error) func() error {
		t.Helper()
		select {
		case resume := <-held:
			return resume
		case <-time.After(4 * time.Second):
			t.Fatal("no reply held")
		}
		return nil
	}
	// A new read may finish before the delayed reply for the same key.
	delayed := func(key string, def bool, change func()) {
		t.Helper()
		held := hold()
		original := make(chan error, 1)
		go func() {
			var value *int32
			var err error
			if def {
				value, err = cache.GetOrDefault(ctx, key, -1)
			} else {
				value, err = cache.Get(ctx, key)
			}
			if err == nil && (value == nil || *value != 10) {
				err = fmt.Errorf("unexpected original result for %s: %v", key, value)
			}
			original <- err
		}()
		select {
		case resume := <-held:
			change()
			check(resume())
		case err := <-original:
			t.Fatal("reply bypassed barrier", err)
		case <-time.After(4 * time.Second):
			t.Fatal("no delayed response")
		}
		check(<-original)
	}
	put("update", 10)
	delayed("update", false, func() { put("update", 11); get("update", 11) })
	get("update", 11)
	put("delete", 10)
	delayed("delete", true, func() { remove("delete") })
	get("delete", -1)

	// Deliver both rows, then change a returned and an omitted key before
	// the terminal response. Only the stable row may warm the cache.
	put("a", 1)
	put("b", 2)
	before := cache.GetNearCacheStats().Size()
	held := hold()
	keys := []string{"a", "b", "missing"}
	if format == "json" {
		keys = append(keys, "a") // JSON folds duplicates, POF rejects them.
	}
	rows := cache.GetAll(ctx, keys)
	for range 2 {
		row := <-rows
		if row == nil {
			t.Fatal(io.ErrUnexpectedEOF)
		}
		check(row.Err)
	}
	resume := wait(held)
	if cache.GetNearCacheStats().Size() != before {
		t.Fatal("provisional rows admitted")
	}
	remove("a")
	put("a", 3)
	put("missing", 4)
	check(resume())
	if row := <-rows; row != nil {
		t.Fatal(row)
	}
	if cache.GetNearCacheStats().Size() != before+1 {
		t.Fatal("expected exactly one clean fill")
	}
	hits := cache.GetNearCacheStats().GetCacheHits()
	get("b", 2)
	get("a", 3)
	get("missing", 4)
	if cache.GetNearCacheStats().GetCacheHits() != hits+1 {
		t.Fatal("expected only b to hit")
	}

	truncate := func() {
		t.Helper()
		check(writer.Truncate(ctx))
		select {
		case <-truncated:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	truncate()
	put("clear", 10)
	delayed("clear", false, func() { check(writer.Clear(ctx)); expect("clear", coherence.EntryDeleted) })
	get("clear", -1)
	put("truncate", 10)
	delayed("truncate", true, truncate)
	get("truncate", -1)

	// A cancelled consumer must release the route before the withheld
	// terminal reply. A subsequent read on the same session must still work.
	put("cancel", 10)
	read, cancelRead := context.WithCancel(ctx)
	defer cancelRead()
	held = hold()
	rows = cache.GetAll(read, []string{"cancel"})
	if row := <-rows; row == nil || row.Err != nil || row.Value != 10 {
		t.Fatal("missing provisional row", row)
	}
	resume = wait(held)
	cancelRead()
	select {
	case row := <-rows:
		if row == nil || !errors.Is(row.Err, context.Canceled) {
			t.Fatal("missing cancellation", row)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("GetAll blocked on terminal response")
	}
	if <-rows != nil || cache.GetNearCacheStats().Size() != 0 {
		t.Fatal("canceled batch admitted")
	}
	check(resume())
	get("cancel", 10)
	truncate()
	_, err := writer.PutWithExpiry(ctx, "ttl", 10, time.Second)
	check(err)
	expect("ttl", coherence.EntryInserted)
	delayed("ttl", false, func() { expect("ttl", coherence.EntryDeleted) })
	get("ttl", -1)
	if cache.GetNearCacheStats().Size() != 0 {
		t.Fatal("unexpected resident or negative entry")
	}
	check(writer.Destroy(ctx))
}
