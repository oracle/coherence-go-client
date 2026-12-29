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
	"testing"
	"time"

	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc/metadata"
)

type bundleAnswer struct {
	value *[]int
	found bool
	err   error
}

func bundledRead(ctx context.Context, b *ReadBundler[string, []int], key string) <-chan bundleAnswer {
	ch := make(chan bundleAnswer, 1)
	go func() { v, ok, err := b.Get(ctx, key); ch <- bundleAnswer{v, ok, err} }()
	return ch
}

func bundleProxy(t *testing.T, size int, delay time.Duration) (*ReadBundler[string, []int], *nearTestClient) {
	t.Helper()
	s, _ := newListenerSession(t, "v0", false)
	m, err := GetNamedMap[string, []int](s, "bundle")
	if err != nil {
		t.Fatal(err)
	}
	bc := m.getBaseClient()
	rpc := &nearTestClient{NamedCacheServiceClient: bc.client, bulk: make(chan *nearTestRows)}
	bc.client = rpc
	b, err := NewReadBundler(m, size, delay)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	return b, rpc
}
func bundledRow(k, v string) *pb.Entry {
	return &pb.Entry{Key: []byte("\x15" + k), Value: []byte("\x15" + v)}
}

func TestBundledReads(t *testing.T) {
	b, rpc := bundleProxy(t, 4, time.Hour)
	ctx := t.Context()
	a := bundledRead(ctx, b, "a")
	duplicate := bundledRead(ctx, b, "a")
	missing := bundledRead(ctx, b, "absent")
	null := bundledRead(ctx, b, "null")
	batch := receiveListener(t, rpc.bulk)
	if len(batch.keys) != 3 {
		t.Fatal("duplicate request", batch.keys)
	}
	batch.rows <- bundledRow(`"null"`, "null")
	batch.rows <- bundledRow(`"\u0061"`, "[1]")
	close(batch.rows)
	one, two := receiveListener(t, a), receiveListener(t, duplicate)
	for _, r := range []bundleAnswer{one, two} {
		if !r.found || r.value == nil || r.err != nil || (*r.value)[0] != 1 {
			t.Fatal(r)
		}
	}
	(*one.value)[0] = 99
	if (*two.value)[0] != 1 {
		t.Fatal("shared mutable reply")
	}
	if out := receiveListener(t, missing); out.found || out.value != nil || out.err != nil {
		t.Fatal(out)
	}
	if out := receiveListener(t, null); !out.found || out.value != nil || out.err != nil {
		t.Fatal(out)
	}
}

func TestBundledCancellation(t *testing.T) {
	b, rpc := bundleProxy(t, 2, time.Hour)
	ctx, cancel := context.WithCancel(t.Context())
	first := bundledRead(ctx, b, "one")
	second := bundledRead(t.Context(), b, "two")
	batch := receiveListener(t, rpc.bulk)
	cancel()
	if !errors.Is(receiveListener(t, first).err, context.Canceled) {
		t.Fatal("missing cancellation")
	}
	if batch.ctx.Err() != nil {
		t.Fatal("canceled sibling")
	}
	batch.rows <- bundledRow(`"two"`, "[2]")
	close(batch.rows)
	if r := receiveListener(t, second); r.err != nil || !r.found {
		t.Fatal(r)
	}
	ctx, cancel = context.WithCancel(t.Context())
	first = bundledRead(ctx, b, "one")
	second = bundledRead(ctx, b, "two")
	batch = receiveListener(t, rpc.bulk)
	cancel()
	receiveListener(t, batch.ctx.Done())
	for _, ch := range []<-chan bundleAnswer{first, second} {
		if !errors.Is(receiveListener(t, ch).err, context.Canceled) {
			t.Fatal("missing cancellation")
		}
	}
	first = bundledRead(t.Context(), b, "late")
	second = bundledRead(t.Context(), b, "later")
	batch = receiveListener(t, rpc.bulk)
	b.Close()
	receiveListener(t, batch.ctx.Done())
	for _, ch := range []<-chan bundleAnswer{first, second, bundledRead(t.Context(), b, "closed")} {
		if !errors.Is(receiveListener(t, ch).err, ErrReadBundlerClosed) {
			t.Fatal("missing close")
		}
	}
}

func TestBundledFailure(t *testing.T) {
	b, rpc := bundleProxy(t, 2, time.Hour)
	for _, bad := range []*pb.Entry{nil, bundledRow(`"a"`, "[1]"), bundledRow(`"unexpected"`, "[1]"), {Key: []byte("\x15\"b\"")}} {
		a := bundledRead(t.Context(), b, "a")
		other := bundledRead(t.Context(), b, "b")
		batch := receiveListener(t, rpc.bulk)
		batch.rows <- bundledRow(`"a"`, "[1]")
		batch.rows <- bad
		close(batch.rows)
		for _, ch := range []<-chan bundleAnswer{a, other} {
			if r := receiveListener(t, ch); r.err == nil || r.found || r.value != nil || (bad == nil && !errors.Is(r.err, io.ErrUnexpectedEOF)) {
				t.Fatal("partial success", r)
			}
		}
	}
	a := bundledRead(t.Context(), b, "a")
	other := bundledRead(t.Context(), b, "b")
	batch := receiveListener(t, rpc.bulk)
	batch.rows <- bundledRow(`"a"`, "[1]")
	batch.rows <- bundledRow(`"b"`, "{")
	close(batch.rows)
	if r := receiveListener(t, a); r.err != nil || !r.found {
		t.Fatal(r)
	}
	if r := receiveListener(t, other); r.err == nil || r.found {
		t.Fatal(r)
	}
}

func TestBundledWindowAndMetadata(t *testing.T) {
	b, rpc := bundleProxy(t, 10, 5*time.Millisecond)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := b.Get(ctx, "a"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	ch := bundledRead(t.Context(), b, "window")
	batch := receiveListener(t, rpc.bulk)
	if len(batch.keys) != 1 {
		t.Fatal(batch.keys)
	}
	close(batch.rows)
	if r := receiveListener(t, ch); r.err != nil || r.found {
		t.Fatal(r)
	}
	for _, id := range []string{"first", "second"} {
		ch = bundledRead(metadata.AppendToOutgoingContext(t.Context(), "request", id), b, "x")
		batch = receiveListener(t, rpc.bulk)
		md, _ := metadata.FromOutgoingContext(batch.ctx)
		if got := md.Get("request"); len(got) != 1 || got[0] != id {
			t.Fatal("lost metadata")
		}
		close(batch.rows)
		if r := receiveListener(t, ch); r.err != nil || r.found {
			t.Fatal(r)
		}
	}
}

func TestBundledLaterReadCannotJoinDispatchedGroup(t *testing.T) {
	b, rpc := bundleProxy(t, 1, time.Hour)
	early := bundledRead(t.Context(), b, "key")
	first := receiveListener(t, rpc.bulk)
	later := bundledRead(t.Context(), b, "key")
	second := receiveListener(t, rpc.bulk)
	second.rows <- bundledRow(`"key"`, "[2]")
	close(second.rows)
	first.rows <- bundledRow(`"key"`, "[1]")
	close(first.rows)
	for n, ch := range []<-chan bundleAnswer{early, later} {
		r := receiveListener(t, ch)
		if !r.found || r.err != nil || (*r.value)[0] != n+1 {
			t.Fatal("result crossed batches", r)
		}
	}
}

func TestBundledWaitingDeadline(t *testing.T) {
	b, rpc := bundleProxy(t, 2, time.Hour)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, _, err := b.Get(ctx, "old"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	first := bundledRead(t.Context(), b, "first")
	second := bundledRead(t.Context(), b, "second")
	batch := receiveListener(t, rpc.bulk)
	if len(batch.keys) != 2 {
		t.Fatal("departed caller retained", batch.keys)
	}
	close(batch.rows)
	for _, ch := range []<-chan bundleAnswer{first, second} {
		if r := receiveListener(t, ch); r.err != nil || r.found {
			t.Fatal(r)
		}
	}
}
