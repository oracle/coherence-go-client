/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"
)

type batchCall struct {
	ctx    context.Context
	req    *pb.PutAllRequest
	result chan error
}
type writeProxy struct {
	bulkClient
	puts chan batchCall
}

func (p *writeProxy) PutAll(ctx context.Context, req *pb.PutAllRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	call := batchCall{ctx, req, make(chan error, 1)}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case p.puts <- call:
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case err := <-call.result:
		return &emptypb.Empty{}, err
	}
}

func writeFixture(t *testing.T, size int, delay time.Duration) (*WriteBundler[string, int], *writeProxy) {
	t.Helper()
	s, _ := newListenerSession(t, "v0", false)
	m, err := GetNamedMap[string, int](s, "writes")
	if err != nil {
		t.Fatal(err)
	}
	bc := m.getBaseClient()
	proxy := &writeProxy{bulkClient{&nearTestClient{NamedCacheServiceClient: bc.client, bulk: make(chan *nearTestRows, 2)}}, make(chan batchCall, 2)}
	bc.client = proxy
	b, err := NewWriteBundler(m, size, delay)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return b, proxy
}
func asyncWrite(fn func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	return done
}

func TestWriteBundleExpiryAndCancellation(t *testing.T) {
	b, p := writeFixture(t, 2, time.Hour)
	b.bc.cacheOpts.DefaultExpiry = 1500 * time.Millisecond
	if err := b.PutWithExpiry(t.Context(), "a", 1, time.Nanosecond); err == nil {
		t.Fatal("invalid expiry was sent")
	}
	ctx, cancel := context.WithCancel(t.Context())
	first := asyncWrite(func() error { return b.Put(ctx, "a", 1) })
	second := asyncWrite(func() error { return b.Put(t.Context(), "b", 2) })
	batch := receiveListener(t, p.puts)
	if batch.req.GetTtl() != 1500 || len(batch.req.Entry) != 2 {
		t.Fatal(batch.req)
	}
	cancel()
	if e := receiveListener(t, first); !errors.Is(e, context.Canceled) || !errors.Is(e, ErrUncertainMutation) || batch.ctx.Err() != nil {
		t.Fatal("cancellation affected another write")
	}
	batch.result <- nil
	if err := receiveListener(t, second); err != nil {
		t.Fatal(err)
	}
	private := metadata.AppendToOutgoingContext(t.Context(), "x-test", "only")
	single := asyncWrite(func() error { return b.PutWithExpiry(private, "c", 3, ExpiryNever) })
	call := receiveListener(t, p.puts)
	headers, _ := metadata.FromOutgoingContext(call.ctx)
	if len(call.req.Entry) != 1 || call.req.GetTtl() != -1 || len(headers.Get("x-test")) != 1 {
		t.Fatal(call.req, headers)
	}
	call.result <- nil
	if err := receiveListener(t, single); err != nil {
		t.Fatal(err)
	}
}

func TestWriteBundleOrderAndExpiry(t *testing.T) {
	b, p := writeFixture(t, 3, 20*time.Millisecond)
	// Unbuffered admission fixes submission order without sleeps.
	queue := func(id string, ttl time.Duration) *bundleWrite {
		r := &bundleWrite{ctx: t.Context(), entry: bundledRow(id, "1"), identity: id, done: make(chan error, 1), ttl: ttl}
		b.incoming <- r
		return r
	}
	a := queue(`"key"`, 0)
	again := queue(`"key"`, 0)
	first := receiveListener(t, p.puts)
	if len(first.req.Entry) != 1 {
		t.Fatal("duplicate key in same request")
	}
	first.result <- nil
	if err := receiveListener(t, a.done); err != nil {
		t.Fatal(err)
	}
	other := asyncWrite(func() error { return b.PutWithExpiry(t.Context(), "other", 3, time.Second) })
	second := receiveListener(t, p.puts)
	if len(second.req.Entry) != 1 || second.req.GetTtl() != 0 || string(second.req.Entry[0].Key) != "\x15\"key\"" {
		t.Fatal(second.req)
	}
	second.result <- nil
	if err := receiveListener(t, again.done); err != nil {
		t.Fatal(err)
	}
	third := receiveListener(t, p.puts)
	if len(third.req.Entry) != 1 || third.req.GetTtl() != 1000 {
		t.Fatal(third.req)
	}
	third.result <- nil
	if err := receiveListener(t, other); err != nil {
		t.Fatal(err)
	}
}

func TestWriteBundleStopsOnUncertainResult(t *testing.T) {
	b, p := writeFixture(t, 2, time.Hour)
	x := asyncWrite(func() error { return b.Remove(t.Context(), "x") })
	y := asyncWrite(func() error { return b.Remove(t.Context(), "y") })
	call := receiveListener(t, p.bulk)
	if len(call.keys) != 2 {
		t.Fatal(call.keys)
	}
	call.rows <- bundledRow(`"x"`, `[true,null]`)
	close(call.rows)
	for _, ch := range []<-chan error{x, y} {
		if err := receiveListener(t, ch); !errors.Is(err, ErrUncertainMutation) {
			t.Fatal("partial mutation reported success")
		}
	}
	if err := b.Put(t.Context(), "x", 2); !errors.Is(err, ErrWriteBundlerClosed) || errors.Is(err, ErrUncertainMutation) {
		t.Fatal(err)
	}
	if len(p.bulk) != 0 || len(p.puts) != 0 {
		t.Fatal("unexpected mutation replay")
	}
}

func TestWriteBundleCloseAndPrecancel(t *testing.T) {
	b, p := writeFixture(t, 1, time.Hour)
	canceled, stop := context.WithCancel(t.Context())
	stop()
	if !errors.Is(b.Put(canceled, "bad", 1), context.Canceled) {
		t.Fatal("pre-canceled request")
	}
	pending := asyncWrite(func() error { return b.Put(t.Context(), "good", 7) })
	call := receiveListener(t, p.puts)
	if len(call.req.Entry) != 1 || string(call.req.Entry[0].Value) != "\x157" {
		t.Fatal(call.req)
	}
	b.Close()
	b.Close()
	receiveListener(t, call.ctx.Done())
	if err := receiveListener(t, pending); !errors.Is(err, ErrWriteBundlerClosed) || !errors.Is(err, ErrUncertainMutation) {
		t.Fatal(err)
	}
	if !b.bc.listenerActive() {
		t.Fatal("worker released source")
	}
}

type cancelOnFence struct {
	nearInvalidator
	cancel context.CancelFunc
}

func (f cancelOnFence) beginNearWrite(_ [][]byte) func() {
	f.cancel()
	return func() {}
}

func TestWriteBundleRechecksCallersAfterFencing(t *testing.T) {
	b, p := writeFixture(t, 2, time.Hour)
	s := b.bc.session
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.clientMutex.Lock()
	s.caches[b.bc.name] = cancelOnFence{cancel: cancel}
	s.clientMutex.Unlock()
	defer func() {
		s.clientMutex.Lock()
		delete(s.caches, b.bc.name)
		s.clientMutex.Unlock()
	}()
	x := asyncWrite(func() error { return b.Put(ctx, "x", 1) })
	y := asyncWrite(func() error { return b.Put(t.Context(), "y", 2) })
	batch := receiveListener(t, p.puts)
	if len(batch.req.Entry) != 1 || string(batch.req.Entry[0].Key) != "\x15\"y\"" {
		t.Fatal(batch.req)
	}
	batch.result <- nil
	if err := receiveListener(t, x); !errors.Is(err, context.Canceled) || errors.Is(err, ErrUncertainMutation) || receiveListener(t, y) != nil {
		t.Fatal("unexpected outcome after fence")
	}
}

func TestWriteBundleRemovalFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		row  *pb.Entry
	}{
		{"interrupted", nil},
		{"duplicate", bundledRow(`"x"`, `[true,null]`)},
		{"unrequested", bundledRow(`"z"`, `[true,null]`)},
		{"false", bundledRow(`"y"`, `[false,null]`)},
		{"unexpected value", bundledRow(`"y"`, `[true,1]`)},
		{"missing marker", bundledRow(`"y"`, `[true]`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, p := writeFixture(t, 2, time.Hour)
			x := asyncWrite(func() error { return b.Remove(t.Context(), "x") })
			y := asyncWrite(func() error { return b.Remove(t.Context(), "y") })
			batch := receiveListener(t, p.bulk)
			batch.rows <- bundledRow(`"x"`, `[true,null]`)
			batch.rows <- tc.row
			close(batch.rows)
			for _, ch := range []<-chan error{x, y} {
				err := receiveListener(t, ch)
				if !errors.Is(err, ErrUncertainMutation) || (tc.row == nil && !errors.Is(err, io.ErrUnexpectedEOF)) {
					t.Fatalf("partial removal: %v", err)
				}
			}
		})
	}
}

type scratchSerializer[T any] struct {
	Serializer[T]
	encode func(T) ([]byte, error)
}

func (s scratchSerializer[T]) Serialize(v T) ([]byte, error) { return s.encode(v) }

type bundleFence struct {
	nearInvalidator
	keys chan string
}

func (f bundleFence) beginNearWrite(keys [][]byte) func() {
	f.keys <- string(keys[0])
	return func() { f.keys <- string(keys[0]) }
}

func TestWriteBundleOwnsSubmittedFrames(t *testing.T) {
	b, p := writeFixture(t, 1, time.Second)
	key, value := []byte("\x15\"old\""), []byte("\x157")
	b.bc.keySerializer = scratchSerializer[string]{b.bc.keySerializer, func(string) ([]byte, error) { return key, nil }}
	b.bc.valueSerializer = scratchSerializer[int]{b.bc.valueSerializer, func(int) ([]byte, error) {
		copy(key[2:], "new")
		return value, nil
	}}
	s := b.bc.session
	f := bundleFence{keys: make(chan string, 2)}
	s.clientMutex.Lock()
	s.caches[b.bc.name] = f
	s.clientMutex.Unlock()
	defer func() {
		s.clientMutex.Lock()
		delete(s.caches, b.bc.name)
		s.clientMutex.Unlock()
	}()
	pending := asyncWrite(func() error { return b.Put(t.Context(), "old", 7) })
	call := receiveListener(t, p.puts)
	value[1] = '8'
	entry := call.req.Entry[0]
	if string(entry.Key) != "\x15\"old\"" || string(entry.Value) != "\x157" || receiveListener(t, f.keys) != string(entry.Key) {
		t.Fatal("changed request or wrong near-cache target", entry)
	}
	call.result <- errors.Join(ErrUncertainMutation, io.ErrUnexpectedEOF)
	if err := receiveListener(t, pending); !errors.Is(err, ErrUncertainMutation) || !errors.Is(err, io.ErrUnexpectedEOF) || receiveListener(t, f.keys) != string(entry.Key) {
		t.Fatal("lost failure or wrong final invalidation", err)
	}
}

// Object[] and Collection can both decode to [true, nil]. Only the first
// is a CompositeProcessor confirmation.
func TestWriteBundlePOFConfirmation(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil, WithFormat("pof"))
	s.pofCodec = pof.NewCodec(nil)
	m, err := GetNamedMap[string, int32](s, "bundle-confirm")
	if err != nil {
		t.Fatal(err)
	}
	fake := &compositeReplyClient{NamedCacheServiceClient: m.getBaseClient().client}
	m.getBaseClient().client = fake
	b, err := NewWriteBundler(m, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	fake.value = []byte{0x15, 0x57, 2, 0x61, 0x64}
	if err = b.Remove(t.Context(), "a"); err != nil {
		t.Fatal(err)
	}
	fake.value = []byte{0x15, 0x55, 2, 0x61, 0x64}
	if err = b.Remove(t.Context(), "a"); !errors.Is(err, ErrUncertainMutation) {
		t.Fatalf("expected uncertain result for POF Collection, got %v", err)
	}
}
