/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"io"
	"strconv"
	"testing"
	"time"

	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Hold read responses independently of the real v0 listener stream.
type nearTestClient struct {
	pb.NamedCacheServiceClient
	gets chan chan *pb.OptionalValue
	bulk chan *nearTestRows
}

func (c *nearTestClient) Get(ctx context.Context, _ *pb.GetRequest, _ ...grpc.CallOption) (*pb.OptionalValue, error) {
	reply := make(chan *pb.OptionalValue, 1)
	select {
	case c.gets <- reply:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case v := <-reply:
		return v, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *nearTestClient) ContainsKey(context.Context, *pb.ContainsKeyRequest, ...grpc.CallOption) (*wrapperspb.BoolValue, error) {
	return wrapperspb.Bool(false), nil
}

type nearTestRows struct {
	pb.NamedCacheService_GetAllClient
	ctx  context.Context
	keys [][]byte
	rows chan *pb.Entry
}

func (c *nearTestClient) GetAll(ctx context.Context, req *pb.GetAllRequest, _ ...grpc.CallOption) (pb.NamedCacheService_GetAllClient, error) {
	rows := &nearTestRows{ctx: ctx, keys: req.Key, rows: make(chan *pb.Entry, 4)}
	select {
	case c.bulk <- rows:
		return rows, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *nearTestRows) Recv() (*pb.Entry, error) {
	select {
	case e, ok := <-s.rows:
		if !ok {
			return nil, io.EOF
		}
		if e == nil {
			return nil, io.ErrUnexpectedEOF
		}
		return e, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func nearTestMap(t *testing.T) (NamedMap[int, string], *nearTestClient, <-chan listenerCall) {
	t.Helper()
	s, calls := newListenerSession(t, "v0", false)
	var m NamedMap[int, string]
	done := runListenerOp(func() error {
		var err error
		m, err = GetNamedMap[int, string](s, "race", WithNearCache(&NearCacheOptions{HighUnits: 512}))
		return err
	})
	sub := receiveListener(t, calls)
	sub.send(t, "ack")
	requireListenerSuccess(t, done)
	bc := m.getBaseClient()
	client := &nearTestClient{NamedCacheServiceClient: bc.client, gets: make(chan chan *pb.OptionalValue), bulk: make(chan *nearTestRows)}
	bc.client = client
	return m, client, calls
}

func noNearFills(t *testing.T, m NamedMap[int, string]) {
	t.Helper()
	l := m.getBaseClient().nearCache
	l.Lock()
	defer l.Unlock()
	if l.activeFills != 0 || len(l.fills) != 0 {
		t.Fatalf("retained %d slots, %d tokens", l.activeFills, len(l.fills))
	}
}

func TestNearFillOverlap(t *testing.T) {
	m, rpc, _ := nearTestMap(t)
	begin := func(ctx context.Context, expected string) <-chan error {
		return runListenerOp(func() error {
			v, err := m.GetOrDefault(ctx, 0, "default")
			if err == nil && (v == nil || *v != expected) {
				return errors.New("wrong GetOrDefault result")
			}
			return err
		})
	}
	reply := func(value string) *pb.OptionalValue {
		return &pb.OptionalValue{Present: true, Value: []byte("\x15" + strconv.Quote(value))}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := begin(ctx, "old")
	old := receiveListener(t, rpc.gets)
	second := begin(t.Context(), "current")
	current := receiveListener(t, rpc.gets)
	cancel()
	if err := receiveListener(t, first); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	old <- reply("old")
	current <- reply("current")
	requireListenerSuccess(t, second)
	cache := m.getBaseClient().nearCache
	if v := cache.Get(0); v == nil || *v != "current" {
		t.Fatal("canceled read removed the new token")
	}
	cache.Clear()

	// A listener invalidates even an absent entry. A late older reply
	// cannot evict or replace the new read's token.
	stale := begin(t.Context(), "old")
	old = receiveListener(t, rpc.gets)
	cache.change(0, nil, nil)
	second = begin(t.Context(), "new")
	current = receiveListener(t, rpc.gets)
	old <- reply("old")
	requireListenerSuccess(t, stale)
	if cache.Size() != 0 {
		t.Fatal("retired read filled the cache")
	}
	current <- reply("new")
	requireListenerSuccess(t, second)
	if v := cache.Get(0); v == nil || *v != "new" {
		t.Fatal("lost newer read")
	}
	cache.Clear()

	for _, miss := range []*pb.OptionalValue{{}, {Present: true, Value: []byte("\x15null")}} {
		done := runListenerOp(func() error {
			v, err := m.GetOrDefault(t.Context(), 0, "default")
			if err == nil && ((miss.Present && v != nil) || (!miss.Present && (v == nil || *v != "default"))) {
				return errors.New("wrong default for presence")
			}
			return err
		})
		receiveListener(t, rpc.gets) <- miss
		requireListenerSuccess(t, done)
		if cache.Size() != 0 {
			t.Fatal("cached null or default")
		}
	}
	noNearFills(t, m)
}

func nearRow(key int, value string) *pb.Entry {
	return &pb.Entry{Key: []byte("\x15" + strconv.Itoa(key)), Value: []byte("\x15" + strconv.Quote(value))}
}

func TestNearFillBulkFailure(t *testing.T) {
	m, rpc, _ := nearTestMap(t)
	for name, bad := range map[string]*pb.Entry{
		"stream": nil, "duplicate": nearRow(0, "bad"), "unrequested": nearRow(2, "bad"),
		"wrapper": {Key: []byte("\x15" + `{"@class":"math.BigInt","value":1}`), Value: []byte("\x15\"bad\"")},
		"decode":  {Key: []byte("\x151"), Value: []byte("\x15{")},
	} {
		t.Run(name, func(t *testing.T) {
			ch := m.GetAll(t.Context(), []int{0, 1, 0})
			call := receiveListener(t, rpc.bulk)
			if len(call.keys) != 2 {
				t.Fatal("duplicate request")
			}
			call.rows <- nearRow(0, "first")
			if first := receiveListener(t, ch); first == nil || first.Err != nil || first.Value != "first" {
				t.Fatal(first)
			}
			call.rows <- bad
			close(call.rows)
			if last := receiveListener(t, ch); last == nil || last.Err == nil {
				t.Fatal("missing terminal error")
			} else if name == "wrapper" && !errors.Is(last.Err, ErrInvalidJSONKey) {
				t.Fatalf("wrong key error: %v", last.Err)
			}
			if receiveListener(t, ch) != nil || m.GetNearCacheStats().Size() != 0 {
				t.Fatal("failed batch admitted")
			}
			noNearFills(t, m)
		})
	}
}

func TestNearFillBoundAndCancellation(t *testing.T) {
	m, rpc, _ := nearTestMap(t)
	l := m.getBaseClient().nearCache
	keys := make([]int, maxNearFills+1)
	for i := range keys {
		keys[i] = i
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ch := m.GetAll(ctx, keys)
	call := receiveListener(t, rpc.bulk)
	l.Lock()
	count := l.activeFills
	l.Unlock()
	if count != maxNearFills || len(call.keys) != len(keys) {
		t.Fatal("wrong admission bound", count, len(call.keys))
	}
	l.Clear()
	bypass := runListenerOp(func() error {
		v, err := m.Get(t.Context(), 0)
		if err == nil && (v == nil || *v != "live") {
			return errors.New("expected backing value")
		}
		return err
	})
	receiveListener(t, rpc.gets) <- &pb.OptionalValue{Present: true, Value: []byte("\x15\"live\"")}
	requireListenerSuccess(t, bypass)
	if l.Size() != 0 {
		t.Fatal("retired reads did not count toward capacity")
	}
	call.rows <- nearRow(0, "first")
	call.rows <- nearRow(1, "second")
	// Cancel without draining. Both the RPC and its producer must exit.
	cancel()
	receiveListener(t, call.ctx.Done())
	for row := range ch {
		if row.Err != nil && !errors.Is(row.Err, context.Canceled) {
			t.Fatal(row.Err)
		}
	}
	noNearFills(t, m)
	ch = m.GetAll(t.Context(), keys)
	call = receiveListener(t, rpc.bulk)
	call.rows <- nearRow(0, "zero")
	call.rows <- nearRow(maxNearFills-1, "last")
	call.rows <- nearRow(maxNearFills, "over")
	close(call.rows)
	n := 0
	for row := range ch {
		if row.Err != nil {
			t.Fatal(row.Err)
		}
		n++
	}
	if n != 3 || l.Size() != 2 || l.Get(0) == nil || l.Get(maxNearFills-1) == nil || l.Get(maxNearFills) != nil {
		t.Fatal("wrong read-through behavior")
	}
	noNearFills(t, m)
}

func TestNearFillGap(t *testing.T) {
	m, rpc, calls := nearTestMap(t)
	bc := m.getBaseClient()
	r := bc.listeners.set.recovery
	old := runListenerOp(func() error { _, err := m.Get(t.Context(), 1); return err })
	held := receiveListener(t, rpc.gets)
	bulk := m.GetAll(t.Context(), []int{2})
	rows := receiveListener(t, rpc.bulk)
	rows.rows <- nearRow(2, "old")
	if row := receiveListener(t, bulk); row == nil || row.Err != nil {
		t.Fatal(row)
	}
	bc.nearCache.Put(0, "cached")
	r.disconnect()
	if ok, err := m.ContainsKey(t.Context(), 0); err != nil || ok {
		t.Fatal("local presence escaped a gap", ok, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	bypass := runListenerOp(func() error {
		v, err := m.Get(ctx, 0)
		if err == nil && (v == nil || *v != "live") {
			return errors.New("stale cache hit during gap")
		}
		return err
	})
	during := receiveListener(t, rpc.gets)
	receiveListener(t, calls).send(t, "ack")
	settled(t, r)
	during <- &pb.OptionalValue{Present: true, Value: []byte("\x15\"live\"")}
	requireListenerSuccess(t, bypass)
	held <- &pb.OptionalValue{Present: true, Value: []byte("\x15\"old\"")}
	close(rows.rows)
	requireListenerSuccess(t, old)
	if receiveListener(t, bulk) != nil {
		t.Fatal("unexpected extra row")
	}
	if bc.nearCache.Size() != 0 {
		t.Fatal("a response crossed generations")
	}
	noNearFills(t, m)
}

func TestNearFillIdentities(t *testing.T) {
	b := baseClient[any, int]{keySerializer: NewSerializer[any](defaultFormat)}
	for _, key := range []any{false, "", float64(0)} {
		if !b.stableNearKey(key) {
			t.Fatalf("stable key %T", key)
		}
	}
	i := 1
	for _, key := range []any{nil, 0, &i, []byte{1}, "\xff"} {
		if b.stableNearKey(key) {
			t.Fatalf("unsafe key %T", key)
		}
	}
}

func TestNearFillEvent(t *testing.T) {
	m, _, _ := nearTestMap(t)
	bc := m.getBaseClient()
	l := bc.nearCache
	key := 0
	for _, raw := range []string{"\x15null", "\x15{", ""} {
		l.Put(0, "old")
		data := []byte(raw)
		event := &mapEvent[int, string]{eventType: EntryUpdated, key: &key, newValueBytes: &data, source: m}
		_ = processNearCacheEvent(l, event)
		if l.Size() != 0 {
			t.Fatal("invalid event retained stale resident value")
		}
	}
	l.Put(0, "old")
	data := []byte("\x15\"new\"")
	if err := processNearCacheEvent(l, &mapEvent[int, string]{eventType: EntryUpdated, key: &key, newValueBytes: &data, source: m}); err != nil {
		t.Fatal(err)
	}
	if got := l.Get(0); got == nil || *got != "new" {
		t.Fatal("resident was not updated")
	}
}

func TestNearFillUnhashableEvent(t *testing.T) {
	s, calls := newListenerSession(t, "v0", false)
	var m NamedMap[any, string]
	done := runListenerOp(func() error {
		var err error
		m, err = GetNamedMap[any, string](s, "mixed", WithNearCache(&NearCacheOptions{HighUnits: 10}))
		return err
	})
	receiveListener(t, calls).send(t, "ack")
	requireListenerSuccess(t, done)
	bc := m.getBaseClient()
	bc.nearCache.Put("resident", "old")
	key := []byte("\x15{\"id\":1}")
	group := bc.listeners.filters[defaultFilter]
	bc.dispatchMapEvent(&mapEvent[any, string]{source: m, eventType: EntryDeleted, keyBytes: &key}, []int64{group.filterID})
	if bc.nearCache.Size() != 0 {
		t.Fatal("unusable key failed to invalidate the cache")
	}
}

// Model the interval after the session has all ACKs but before this
// handle's queued user callbacks have resumed.
func TestNearFillAfterAcknowledgement(t *testing.T) {
	m, _, _ := nearTestMap(t)
	bc := m.getBaseClient()
	bc.listenerGap()
	_, f := bc.lookupNear(bc.nearGeneration(), 0)
	if f == nil {
		t.Fatal("expected admission on acknowledged stream")
	}
	old := "old"
	f.value = &old
	key := 0
	data := []byte("\x15\"new\"")
	group := bc.listeners.filters[defaultFilter]
	bc.dispatchMapEvent(&mapEvent[int, string]{source: m, eventType: EntryUpdated, key: &key, newValueBytes: &data}, []int64{group.filterID})
	bc.listenerReady()
	bc.finishNear(t.Context(), key, f, true)
	if bc.nearCache.Size() != 0 {
		t.Fatal("missed event before callback worker resumed")
	}
	noNearFills(t, m)
}

func TestLookupFrame(t *testing.T) {
	m, rpc, _ := nearTestMap(t)
	for _, frame := range [][]byte{nil, []byte("bad"), []byte("\x15null")} {
		done := runListenerOp(func() error {
			v, present, err := m.Lookup(t.Context(), 0)
			if v != nil || present != (err == nil) || present != (len(frame) == 5) {
				return errors.New("missing or malformed frame treated as a mapping")
			}
			return nil
		})
		receiveListener(t, rpc.gets) <- &pb.OptionalValue{Present: true, Value: frame}
		requireListenerSuccess(t, done)
	}
	noNearFills(t, m)
}
