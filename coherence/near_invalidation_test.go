/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestNearInvalidateOptions(t *testing.T) {
	for _, bad := range []NearCacheOptions{
		{InvalidationStrategy: ListenAllInvalidate},
		{InvalidationStrategy: ListenAllInvalidate, TTL: time.Second},
		{InvalidationStrategy: ListenAllInvalidate, HighUnits: -1},
		{InvalidationStrategy: ListenAllInvalidate, HighUnitsMemory: -1},
		{InvalidationStrategy: ListenAllInvalidate, HighUnits: 10, HighUnitsMemory: 1024},
		{InvalidationStrategy: 99, HighUnits: 10},
	} {
		if ensureNearCacheOptions(&bad) == nil {
			t.Fatal("accepted", bad)
		}
	}
	if err := ensureNearCacheOptions(&NearCacheOptions{TTL: time.Second}); err != nil {
		t.Fatal(err)
	}
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			options := NearCacheOptions{InvalidationStrategy: ListenAllInvalidate, HighUnits: 3}
			var m NamedMap[int, string]
			done := runListenerOp(func() error {
				var err error
				m, err = GetNamedMap[int, string](s, "test", WithNearCache(&options))
				return err
			})
			sub := receiveListener(t, calls)
			if !sub.subscribe || !sub.lite {
				t.Fatal("expected lite subscription")
			}
			sub.send(t, "ack")
			requireListenerSuccess(t, done)
			if options.PruneFactor != 0 {
				t.Fatal("caller options changed")
			}
			same, err := GetNamedMap[int, string](s, "test", WithNearCache(&options))
			if err != nil || same != m {
				t.Fatal("existing handle", err)
			}
			options.InvalidationStrategy = ListenAll
			if _, err = GetNamedMap[int, string](s, "test", WithNearCache(&options)); err == nil {
				t.Fatal("strategy mismatch accepted")
			}
			for _, value := range []any{m, m.GetNearCacheStats()} {
				if !strings.Contains(fmt.Sprint(value), "ListenAllInvalidate") {
					t.Fatal(value)
				}
			}
			bc := m.getBaseClient()
			l := bc.nearCache
			l.Put(0, "old")
			recovery := bc.listeners.set.recovery
			loseListeners(t, recovery)
			restore := receiveListener(t, calls)
			if !restore.lite || restore.filterID != sub.filterID || l.Size() != 0 || bc.nearGeneration() != nil {
				t.Fatal("unsafe restoration")
			}
			restore.send(t, "ack")
			settled(t, recovery)
			l.Put(0, "old")
			// A public full subscription upgrades the wire group. Its callback
			// must observe the eviction even when a full value was supplied.
			seen := make(chan bool, 1)
			public := NewMapListener[int, string]().OnAny(func(e MapEvent[int, string]) {
				val, err := e.NewValue()
				seen <- err == nil && val != nil && *val == "new" && l.Size() == 0
			})
			done = runListenerOp(func() error { return m.AddListener(t.Context(), public) })
			upgrade := receiveListener(t, calls)
			if upgrade.lite {
				t.Fatal("missing upgrade")
			}
			upgrade.send(t, "ack", "new")
			requireListenerSuccess(t, done)
			if !receiveListener(t, seen) {
				t.Fatal("full event refreshed invalidate-only entry")
			}
			l.Put(0, "stale")
			s.Close()
			if l.Size() != 0 || l.SizeBytes() != 0 || bc.nearGeneration() != nil {
				t.Fatal("session close retained cache")
			}
		})
	}
}

func invalidateTestMap(t *testing.T, options NearCacheOptions) NamedMap[int, string] {
	t.Helper()
	s, calls := newListenerSession(t, "v0", false)
	var m NamedMap[int, string]
	options.InvalidationStrategy = ListenAllInvalidate
	done := runListenerOp(func() error {
		var err error
		m, err = GetNamedMap[int, string](s, "writes", WithNearCache(&options))
		return err
	})
	receiveListener(t, calls).send(t, "ack")
	requireListenerSuccess(t, done)
	return m
}

func TestNearInvalidateBytes(t *testing.T) {
	// 2 bytes for the key and 4 for the string, including both format markers.
	m := invalidateTestMap(t, NearCacheOptions{HighUnitsMemory: 12, PruneFactor: 1})
	bc := m.getBaseClient()
	rpc := &nearTestClient{gets: make(chan chan *pb.OptionalValue), bulk: make(chan *nearTestRows)}
	bc.client = rpc
	rows := m.GetAll(t.Context(), []int{0, 1, 2})
	call := receiveListener(t, rpc.bulk)
	call.rows <- nearRow(0, "a")
	call.rows <- nearRow(1, "b")
	call.rows <- nearRow(2, "oversized")
	close(call.rows)
	for row := range rows {
		if row.Err != nil {
			t.Fatal(row.Err)
		}
	}
	l := bc.nearCache
	if l.SizeBytes() != 12 || l.Size() != 2 || l.Get(2) != nil {
		t.Fatal(l)
	}
	done := runListenerOp(func() error { _, err := m.Get(t.Context(), 3); return err })
	receiveListener(t, rpc.gets) <- &pb.OptionalValue{Present: true, Value: nearRow(3, "long").Value}
	requireListenerSuccess(t, done)
	if l.SizeBytes() != 9 || l.Size() != 1 || l.Get(3) == nil {
		t.Fatal(l)
	}
	m.Release()
	if l.Size() != 0 || l.SizeBytes() != 0 {
		t.Fatal("release retained entries")
	}
}

func TestNearInvalidateDecodeFailure(t *testing.T) {
	m := invalidateTestMap(t, NearCacheOptions{HighUnits: 1})
	bc := m.getBaseClient()
	l := bc.nearCache
	l.Put(0, "old")
	_, f := bc.lookupNear(bc.nearGeneration(), 1)
	data := []byte("\x15{")
	group := bc.listeners.filters[defaultFilter]
	bc.dispatchMapEvent(&mapEvent[int, string]{source: m, keyBytes: &data, eventType: EntryUpdated}, []int64{group.filterID})
	value := "old"
	f.value = &value
	bc.finishNear(t.Context(), 1, f, true)
	if hit, fill := bc.lookupNear(bc.nearGeneration(), 0); hit != nil || fill != nil || l.Size() != 0 {
		t.Fatal("admitted after lost key")
	}
	noNearFills(t, m)
}

type mutationClient struct {
	pb.NamedCacheServiceClient
	writes chan chan error
	bulk   chan *nearTestRows
}

func (c *mutationClient) Put(ctx context.Context, _ *pb.PutRequest, _ ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	finish := make(chan error, 1)
	c.writes <- finish
	select {
	case err := <-finish:
		return &wrapperspb.BytesValue{}, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func (c *mutationClient) InvokeAll(ctx context.Context, req *pb.InvokeAllRequest, _ ...grpc.CallOption) (pb.NamedCacheService_InvokeAllClient, error) {
	r := &nearTestRows{ctx: ctx, keys: req.Keys, rows: make(chan *pb.Entry, 4)}
	c.bulk <- r
	return r, nil
}

func TestNearInvalidateMutations(t *testing.T) {
	m := invalidateTestMap(t, NearCacheOptions{HighUnits: 4})
	bc := m.getBaseClient()
	l := bc.nearCache
	c := &mutationClient{writes: make(chan chan error), bulk: make(chan *nearTestRows)}
	bc.client = c
	begin := func(ctx context.Context) <-chan error {
		return runListenerOp(func() error { _, err := m.Put(ctx, 1, "write"); return err })
	}
	l.Put(0, "other")
	_, fill := bc.lookupNear(bc.nearGeneration(), 1)
	first := begin(t.Context())
	ack := receiveListener(t, c.writes)
	old := "old"
	fill.value = &old
	bc.finishNear(t.Context(), 1, fill, true)
	if l.Get(1) != nil || l.Get(0) == nil {
		t.Fatal("pre-write invalidation scope")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	second := begin(ctx)
	receiveListener(t, c.writes)
	l.Put(1, "during")
	ack <- nil
	requireListenerSuccess(t, first)
	if l.Get(1) != nil {
		t.Fatal("write-through after success")
	}
	l.Put(1, "uncertain")
	cancel()
	if err := receiveListener(t, second); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if l.Get(1) != nil || l.Get(0) == nil {
		t.Fatal("overlapping failure retained data")
	}
	noNearFills(t, m)

	proc := processors.ConditionalRemove(filters.Always())
	for _, terminal := range []string{"complete", "error", "cancel"} {
		t.Run(terminal, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			keys := []int{1}
			l.Put(1, "before")
			ch := InvokeAllKeys[int, string, string](ctx, m, keys, proc)
			req := receiveListener(t, c.bulk)
			keys[0] = 0
			if l.Get(1) != nil || l.Get(0) == nil {
				t.Fatal("unexpected key scope")
			}
			l.Put(1, "in flight")
			req.rows <- nearRow(1, "row")
			if row := receiveListener(t, ch); row == nil || row.Value != "row" || l.Get(1) != nil {
				t.Fatal(row)
			}
			l.Put(1, "partial")
			switch terminal {
			case "complete":
				close(req.rows)
			case "error":
				req.rows <- nil
			case "cancel":
				cancel()
			}
			if terminal != "complete" {
				if row := receiveListener(t, ch); row == nil || row.Err == nil {
					t.Fatal("missing failure")
				}
			}
			if receiveListener(t, ch) != nil || l.Get(1) != nil || l.Get(0) == nil {
				t.Fatal("incorrect terminal invalidation")
			}
			receiveListener(t, req.ctx.Done())
		})
	}
	for _, all := range []bool{true, false} {
		l.Put(0, "before")
		var ch <-chan *StreamedEntry[int, string]
		if all {
			ch = InvokeAll[int, string, string](t.Context(), m, proc)
		} else {
			ch = InvokeAllFilter[int, string, string](t.Context(), m, filters.Never(), proc)
		}
		req := receiveListener(t, c.bulk)
		if l.Size() != 0 {
			t.Fatal("missing initial purge")
		}
		l.Put(0, "during")
		close(req.rows)
		if receiveListener(t, ch) != nil || l.Size() != 0 {
			t.Fatal("missing final purge")
		}
	}
}

func TestNearInvalidateClosedBeforeAck(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			done := runListenerOp(func() error {
				_, err := GetNamedCache[int, string](s, "closing", WithNearCache(&NearCacheOptions{
					HighUnits: 5, InvalidationStrategy: ListenAllInvalidate,
				}))
				return err
			})
			receiveListener(t, calls)
			s.Close()
			if receiveListener(t, done) == nil || s.getNamedCacheClient("closing") != nil {
				t.Fatal("published unacknowledged near cache on closed session")
			}
		})
	}
}

func TestNearInvalidateReleaseAndReuse(t *testing.T) {
	for _, strategy := range []InvalidationStrategyType{ListenAll, ListenAllInvalidate} {
		s, calls := newListenerSession(t, "v1", false)
		open := func() NamedCache[int, string] {
			var c NamedCache[int, string]
			done := runListenerOp(func() error {
				var err error
				c, err = GetNamedCache[int, string](s, "same", WithNearCache(&NearCacheOptions{
					HighUnits: 5, InvalidationStrategy: strategy,
				}))
				return err
			})
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
			return c
		}
		old := open()
		finish := s.fenceNear("same")
		done := runListenerOp(func() error { old.Release(); return nil })
		receiveListener(t, calls).send(t, "ack")
		requireListenerSuccess(t, done)
		current := open()
		l := current.getBaseClient().nearCache
		l.Put(0, "current")
		old.Release()
		finish()
		if s.getNamedCacheClient("same") != current || l.Get(0) == nil {
			t.Fatal("late cleanup affected replacement")
		}

	}
}

func TestNearInvalidateMalformedEnvelope(t *testing.T) {
	s, calls := newListenerSession(t, "v1", false)
	var c NamedCache[int, string]
	done := runListenerOp(func() error {
		var err error
		c, err = GetNamedCache[int, string](s, "malformed", WithNearCache(&NearCacheOptions{
			HighUnits: 2, InvalidationStrategy: ListenAllInvalidate,
		}))
		return err
	})
	receiveListener(t, calls).send(t, "ack")
	requireListenerSuccess(t, done)
	bc := c.getBaseClient()
	bc.nearCache.Put(0, "old")
	s.v1StreamManagerCache.processResponse(0, &responseMessage{namedCacheResponse: &pb1.NamedCacheResponse{
		CacheId: *s.getCacheID("malformed"), Type: pb1.ResponseType_MapEvent,
	}})
	restore := receiveListener(t, calls)
	if !restore.lite || bc.nearGeneration() != nil || bc.nearCache.Size() != 0 {
		t.Fatal("unreadable event did not fence the near cache")
	}
	restore.send(t, "ack")
	settled(t, &s.cacheRecovery)
	if bc.nearGeneration() == nil {
		t.Fatal("missing acknowledged replacement")
	}
}

func nearPOFMap[K comparable, V any](t *testing.T, reg *pof.Registry) (NamedMap[K, V], listenerCall) {
	t.Helper()
	s, calls := newListenerSession(t, "v0", false)
	s.sessOpts.Format = "pof"
	s.pofCodec = pof.NewCodec(reg)
	var m NamedMap[K, V]
	done := runListenerOp(func() error {
		var err error
		m, err = GetNamedMap[K, V](s, "typed", WithNearCache(&NearCacheOptions{
			InvalidationStrategy: ListenAllInvalidate, HighUnits: 8,
		}))
		return err
	})
	sub := receiveListener(t, calls)
	if !sub.subscribe || !sub.lite {
		t.Fatal("expected an all-entry lite subscription")
	}
	sub.send(t, "ack")
	requireListenerSuccess(t, done)
	return m, sub
}

func TestNearPOFIncompatibleKey(t *testing.T) {
	type key struct{ ID int64 }
	var reg pof.Registry
	err := pof.Register(&reg, 10001, 0, func(w *pof.Writer, k key) {
		w.Write(0, "west")
		w.Write(1, k.ID)
	}, func(r *pof.Reader) key { return key{pof.Read[int64](r, 1)} })
	if err != nil {
		t.Fatal(err)
	}
	m, sub := nearPOFMap[key, string](t, &reg)
	bc := m.getBaseClient()
	rpc := &nearTestClient{NamedCacheServiceClient: bc.client, bulk: make(chan *nearTestRows)}
	bc.client = rpc

	// The writer expects primitive long. A boxed Long(1) decodes to the
	// same Go ID but addresses a different entry in the backing cache.
	boxed, err := pof.Encode(pof.UserType{TypeID: 10001, Fields: []pof.Field{
		{Index: 0, Value: "west"}, {Index: 1, Value: int64(1)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	bad := boxed.Bytes()
	good, err := bc.keySerializer.Serialize(key{42})
	if err != nil {
		t.Fatal(err)
	}
	ch := m.GetAll(t.Context(), []key{{42}, {1}})
	call := receiveListener(t, rpc.bulk)
	value := []byte{0x15, 0x4e, 1, 'v'}
	call.rows <- &pb.Entry{Key: good, Value: value}
	if first := receiveListener(t, ch); first == nil || first.Err != nil || first.Value != "v" {
		t.Fatal(first)
	}
	call.rows <- &pb.Entry{Key: bad, Value: value}
	close(call.rows)
	if last := receiveListener(t, ch); last == nil || !errors.Is(last.Err, pof.ErrUnsupported) {
		t.Fatal("missing key error", last)
	}
	if receiveListener(t, ch) != nil || bc.nearCache.Size() != 0 {
		t.Fatal("admitted rows from a failed batch")
	}

	bc.nearCache.Put(key{1}, "warm")
	if bc.nearCache.Size() != 1 {
		t.Fatal("failed to warm near cache")
	}
	event := &mapEvent[key, string]{source: m, keyBytes: &bad, eventType: EntryUpdated}
	bc.dispatchMapEvent(event, []int64{sub.filterID})
	if hit, fill := bc.lookupNear(bc.nearGeneration(), key{1}); hit != nil || fill != nil || bc.nearCache.Size() != 0 {
		t.Fatal("continued caching after an incompatible listener key")
	}
}

// Even a fully resident request must satisfy the same POF identity and
// duplicate checks as a request sent to the server.
func TestNearPOFKeys(t *testing.T) {
	m, sub := nearPOFMap[any, []byte](t, nil)
	bc := m.getBaseClient()
	l := bc.nearCache
	keys := []any{int32(1), int64(1), true, float64(0)}
	for i, k := range keys {
		l.Put(k, []byte{byte(i)})
	}
	for _, batch := range [][]any{{true, true}, {int32(1), int(1)}, {true, []byte{1}}, {math.Copysign(0, -1)}} {
		ch := m.GetAll(t.Context(), batch)
		if v := <-ch; v == nil || !errors.Is(v.Err, pof.ErrUnsupported) || <-ch != nil {
			t.Fatal("accepted invalid keys", batch, v)
		}
	}
	if _, err := m.Get(t.Context(), math.Copysign(0, -1)); !errors.Is(err, pof.ErrUnsupported) {
		t.Fatal("aliased negative zero", err)
	}
	if l.GetCacheHits() != 0 || l.GetCacheMisses() != 0 {
		t.Fatal("invalid request changed hit or miss counters")
	}
	for i, key := range keys {
		v, err := m.Get(t.Context(), key)
		if err != nil || v == nil || len(*v) != 1 || (*v)[0] != byte(i) {
			t.Fatal("missing typed key", key, err)
		}
	}
	frame, err := bc.keySerializer.Serialize(int64(1))
	if err != nil {
		t.Fatal(err)
	}
	event := &mapEvent[any, []byte]{source: m, keyBytes: &frame, eventType: EntryUpdated}
	bc.dispatchMapEvent(event, []int64{sub.filterID})
	if l.Size() != 3 || l.Get(int64(1)) != nil || l.Get(int32(1)) == nil {
		t.Fatal("lost Integer/Long identity")
	}

	// A compact integer has no boxed width. Guessing would risk a stale hit.
	bad := []byte{0x15, 0x6a}
	bc.dispatchMapEvent(&mapEvent[any, []byte]{source: m, keyBytes: &bad, eventType: EntryDeleted}, []int64{sub.filterID})
	if hit, fill := bc.lookupNear(bc.nearGeneration(), true); hit != nil || fill != nil || l.Size() != 0 {
		t.Fatal("continued caching after a non-canonical event key")
	}
}

func TestEmptyInvocationIsLocal(t *testing.T) {
	m := invalidateTestMap(t, NearCacheOptions{HighUnits: 4})
	bc := m.getBaseClient()
	c := &mutationClient{bulk: make(chan *nearTestRows, 1)}
	bc.client = c
	bc.nearCache.Put(0, "resident")
	proc := processors.ConditionalRemove(filters.Always())
	for _, keys := range [][]int{nil, {}} {
		ctx, cancel := context.WithCancel(t.Context())
		ch := InvokeAllKeys[int, string, string](ctx, m, keys, proc)
		select {
		case req := <-c.bulk:
			close(req.rows)
			cancel()
			t.Fatal("empty invocation reached the proxy")
		case row, ok := <-ch:
			if ok {
				cancel()
				t.Fatalf("unexpected row: %+v", row)
			}
		}
		cancel()
		if err := InvokeAllKeysBlind(t.Context(), m, keys, proc); err != nil {
			t.Fatal(err)
		}
		if err := InvokeAllKeysBlind(ctx, m, keys, proc); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation lost: %v", err)
		}
		if bc.nearCache.Get(0) == nil {
			t.Fatal("empty invocation evicted a resident key")
		}
	}
}

func TestMissingInvokeFilter(t *testing.T) {
	type optionalFilter struct{ filters.Filter }
	var typed *optionalFilter
	m := invalidateTestMap(t, NearCacheOptions{HighUnits: 4})
	bc := m.getBaseClient()
	bc.nearCache.Put(0, "resident")
	p := processors.ConditionalRemove(filters.Always())
	for _, f := range []filters.Filter{nil, typed} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		rows := InvokeAllFilter[int, string, string](ctx, m, f, p)
		if r := <-rows; r == nil || !errors.Is(r.Err, ErrMissingInvokeFilter) {
			t.Fatalf("channel: %+v", r)
		}
		if _, ok := <-rows; ok {
			t.Fatal("extra channel result")
		}
		if err := InvokeAllFilterBlind(ctx, m, f, p); !errors.Is(err, ErrMissingInvokeFilter) {
			t.Fatalf("blind: %v", err)
		}
		count := 0
		for _, err := range StreamInvokeAllFilter[int, string, string](ctx, m, f, p) {
			if !errors.Is(err, ErrMissingInvokeFilter) {
				t.Fatal(err)
			}
			count++
		}
		if count != 1 || bc.nearCache.Get(0) == nil {
			t.Fatal("invalid error count or evicted resident")
		}
		cancel()
		if err := InvokeAllFilterBlind(ctx, m, f, p); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation lost: %v", err)
		}
	}
}
