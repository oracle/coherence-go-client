/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The test controls exactly when rows, competing writes and terminal
// responses cross the wire. The session's source stream remains independent.
type viewProxy struct {
	v1.UnimplementedProxyServiceServer
	calls     chan viewCall
	removed   chan int64
	interrupt atomic.Bool
}

type viewCall struct {
	keysOnly bool
	agent    []byte
	stream   v1.ProxyService_SubChannelServer
	id       int64
	filter   []byte
	listener *v1.MapListenerRequest
}

func (p *viewProxy) SubChannel(stream v1.ProxyService_SubChannelServer) error {
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		c := viewCall{stream: stream, id: req.Id}
		if req.GetInit() != nil {
			if err := stream.Send(&v1.ProxyResponse{Id: req.Id, Response: &v1.ProxyResponse_Init{Init: &v1.InitResponse{ProtocolVersion: 1}}}); err != nil {
				return err
			}
			continue
		}
		op := &v1.NamedCacheRequest{}
		if err = req.GetMessage().UnmarshalTo(op); err != nil {
			return err
		}
		switch op.Type {
		case v1.NamedCacheRequestType_EnsureCache:
			if err = sendCacheResponse(stream, c.id, &v1.NamedCacheResponse{CacheId: 1}); err != nil {
				return err
			}
			if err = c.complete(); err != nil {
				return err
			}
			continue
		case v1.NamedCacheRequestType_MapListener:
			c.listener = &v1.MapListenerRequest{}
			if err = op.Message.UnmarshalTo(c.listener); err != nil {
				return err
			}
			c.filter = c.listener.KeyOrFilter.GetFilter()
			if !c.listener.Subscribe {
				p.removed <- c.listener.FilterId
				if err = c.complete(); err != nil {
					return err
				}
				continue
			}
		case v1.NamedCacheRequestType_Invoke, v1.NamedCacheRequestType_Aggregate:
			q := &v1.ExecuteRequest{}
			if err = op.Message.UnmarshalTo(q); err != nil {
				return err
			}
			c.filter, c.agent = q.Keys.GetFilter(), q.Agent
		case v1.NamedCacheRequestType_QueryEntries, v1.NamedCacheRequestType_QueryKeys:
			c.keysOnly = op.Type == v1.NamedCacheRequestType_QueryKeys
			if p.interrupt.Swap(false) {
				return nil
			}
			q := &v1.QueryRequest{}
			if err = op.Message.UnmarshalTo(q); err != nil {
				return err
			}
			c.filter = q.Filter
		default:
			return fmt.Errorf("unexpected view operation %v", op.Type)
		}
		select {
		case p.calls <- c:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func (c viewCall) complete() error {
	return c.stream.Send(&v1.ProxyResponse{Id: c.id, Response: &v1.ProxyResponse_Complete{Complete: &v1.Complete{}}})
}

func (c viewCall) ack(t *testing.T) {
	t.Helper()
	if err := c.complete(); err != nil {
		t.Fatal(err)
	}
}

func (c viewCall) reject(t *testing.T) {
	t.Helper()
	if err := c.stream.Send(&v1.ProxyResponse{Id: c.id, Response: &v1.ProxyResponse_Error{Error: &v1.ErrorMessage{Message: "rejected"}}}); err != nil {
		t.Fatal(err)
	}
}

func (c viewCall) row(t *testing.T, key, value string) {
	t.Helper()
	msg, err := anypb.New(&v1.BinaryKeyAndValue{Key: []byte("\x15" + strconv.Quote(key)), Value: []byte("\x15" + value)})
	if err != nil {
		t.Fatal(err)
	}
	if err = sendCacheResponse(c.stream, c.id, &v1.NamedCacheResponse{CacheId: 1, Message: msg}); err != nil {
		t.Fatal(err)
	}
}

func (c viewCall) update(t *testing.T, key, value string) {
	t.Helper()
	var data []byte
	if value != "" {
		data = []byte("\x15" + value)
	}
	event := &v1.MapEventMessage{Id: 2, FilterIds: []int64{c.listener.FilterId}, Key: []byte("\x15" + strconv.Quote(key)), NewValue: data}
	msg, err := anypb.New(event)
	if err != nil {
		t.Fatal(err)
	}
	if err = sendCacheResponse(c.stream, 0, &v1.NamedCacheResponse{CacheId: 1, Type: v1.ResponseType_MapEvent, Message: msg}); err != nil {
		t.Fatal(err)
	}
}

func startViewProxy(t *testing.T) (*viewProxy, *coherence.Session) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	p := &viewProxy{calls: make(chan viewCall, 10), removed: make(chan int64, 64)}
	v1.RegisterProxyServiceServer(server, p)
	go func() { _ = server.Serve(l) }()
	t.Cleanup(server.Stop)
	s, err := coherence.NewSession(t.Context(), coherence.WithAddress(l.Addr().String()), coherence.WithPlainText())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return p, s
}

func (p *viewProxy) next(t *testing.T) viewCall {
	t.Helper()
	select {
	case c := <-p.calls:
		return c
	case <-time.After(4 * time.Second):
		t.Fatal("missing view request")
	}
	return viewCall{}
}

func (p *viewProxy) subscription(t *testing.T, mask int) viewCall {
	t.Helper()
	c := p.next(t)
	var filter struct{ Mask int }
	if c.listener == nil || c.listener.Lite != (mask == 0x14 || mask == 0x09) || json.Unmarshal(c.filter[1:], &filter) != nil || filter.Mask != mask {
		t.Fatalf("expected subscription %#x, got %q", mask, c.filter)
	}
	return c
}

func (p *viewProxy) query(t *testing.T, count int) (viewCall, []string) {
	t.Helper()
	c := p.next(t)
	var filter struct{ Keys []string }
	if c.listener != nil || json.Unmarshal(c.filter[1:], &filter) != nil || len(filter.Keys) != count {
		t.Fatalf("expected query for %d keys, got %q", count, c.filter)
	}
	return c, filter.Keys
}

type viewResult[V any] struct {
	view *coherence.ContinuousQueryCache[string, V]
	err  error
}

func createView[V any](ctx context.Context, m coherence.NamedMap[string, V], f filters.Filter, opts ...coherence.ViewOption) <-chan viewResult[V] {
	done := make(chan viewResult[V], 1)
	go func() {
		v, err := coherence.NewContinuousQueryCache(ctx, m, f, opts...)
		done <- viewResult[V]{v, err}
	}()
	return done
}

func TestViewBootstrap(t *testing.T) {
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedMap[string, int32](s, "test")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	values := []int32{12, 13, 14}
	done := createView(ctx, m, filters.In(extractors.Identity[int32](), values), coherence.WithViewDirtyKeys(257))
	remove := p.subscription(t, 0x14)
	values[1] = 999
	remove.update(t, "0", "")
	remove.ack(t)
	upsert := p.subscription(t, 0x29)
	upsert.update(t, "1", "12")
	upsert.ack(t)
	scan, _ := p.query(t, 0)
	scan.row(t, "0", "12")
	for i := 2; i < 257; i++ {
		upsert.update(t, strconv.Itoa(i), "12")
	}
	scan.ack(t)
	first, keys := p.query(t, 256)
	redirty := keys[0]
	first.row(t, redirty, "13")
	first.ack(t)
	second, _ := p.query(t, 1)
	upsert.update(t, redirty, "14")
	second.ack(t)
	last, again := p.query(t, 1)
	if again[0] != redirty {
		t.Fatalf("rechecked %v instead of %s", again, redirty)
	}
	for _, c := range []viewCall{remove, upsert, scan, first, second, last} {
		if strings.Contains(string(c.filter), "999") || !strings.Contains(string(c.filter), "12,13,14") {
			t.Fatalf("predicate changed: %q", c.filter)
		}
	}
	select {
	case <-done:
		t.Fatal("published before final repair")
	default:
	}
	last.row(t, redirty, "14")
	last.ack(t)
	result := <-done
	if result.err != nil {
		t.Fatal(result.err)
	}
	v := result.view
	cancel()
	defer v.Close()
	got, err := v.Snapshot()
	if err != nil || !maps.Equal(got, map[string]int32{redirty: 14}) {
		t.Fatalf("snapshot %v: %v", got, err)
	}
	v.Close()
	for _, id := range []int64{upsert.listener.FilterId, remove.listener.FilterId} {
		select {
		case got := <-p.removed:
			if got != id {
				t.Fatalf("removed %d, want %d", got, id)
			}
		default:
			t.Fatal("registration leaked")
		}
	}
}

func TestViewRollback(t *testing.T) {
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedCache[string, int32](s, "rollback")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	children := []filters.Filter{nil}
	cycle := filters.All(children...)
	children[0] = cycle
	for _, invalid := range []filters.Filter{
		nil, cycle, filters.NewEventFilterFromMask(filters.MaskAll), filters.InKeySet(filters.Always(), "a"),
		filters.Not(filters.Always().AssociatedWith("a")),
		filters.IsNil(extractors.Multi("owner,balance")),
		filters.Equal(extractors.Key(extractors.Extract[int32]("length()")), int32(1)),
		filters.Like(extractors.Extract[string]("owner..name"), "%", false),
		filters.Regex(extractors.Extract[string]("owner.name()"), "A.*"),
		filters.IsNotNil(extractors.Chain[string](extractors.Key[string](), extractors.Extract[string]("name"))),
		filters.IsNil(extractors.Pof[string](0)), // valid only on POF sessions
	} {
		if _, err := coherence.NewContinuousQueryCache(ctx, m, invalid); err == nil {
			t.Fatalf("accepted %T", invalid)
		}
	}
	done := createView(ctx, m, aboveTen())
	first := p.subscription(t, 0x14)
	first.ack(t)
	p.subscription(t, 0x29).reject(t)
	if r := <-done; r.view != nil || r.err == nil || !strings.Contains(r.err.Error(), "rejected") {
		t.Fatalf("failed subscription: %+v", r)
	}
	select {
	case id := <-p.removed:
		if id != first.listener.FilterId {
			t.Fatal(id)
		}
	default:
		t.Fatal("missing rollback")
	}

	done = createView(ctx, m, aboveTen())
	p.subscription(t, 0x14).ack(t)
	p.subscription(t, 0x29).ack(t)
	scan, _ := p.query(t, 0)
	scan.row(t, "a", "11")
	cancel()
	if r := <-done; r.view != nil || !errors.Is(r.err, context.Canceled) {
		t.Fatalf("partial scan: %+v", r)
	}
	select {
	case <-scan.stream.Context().Done():
	case <-time.After(3 * time.Second):
		t.Fatal("private stream left open")
	}
}

func TestViewOwnership(t *testing.T) {
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedCache[string, []int](s, "owned")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	done := createView(ctx, m, filters.Always())
	p.subscription(t, 0x14).ack(t)
	p.subscription(t, 0x29).ack(t)
	scan, _ := p.query(t, 0)
	scan.row(t, "a", "[1,2]")
	scan.row(t, "b", "null")
	scan.ack(t)
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	v := r.view
	defer v.Close()
	value, ok, err := v.Get("a")
	if !ok || err != nil {
		t.Fatal(ok, err)
	}
	value[0] = 99
	snapshot, err := v.Snapshot()
	if err != nil || snapshot["a"][0] != 1 {
		t.Fatalf("snapshot %v %v", snapshot, err)
	}
	snapshot["a"][0] = 88
	delete(snapshot, "b")
	if a, _, err := v.Get("a"); err != nil || a[0] != 1 {
		t.Fatal(a, err)
	}
	if b, ok, err := v.Get("b"); err != nil || !ok || b != nil {
		t.Fatal(b, ok, err)
	}
	if _, ok, err := v.Get("missing"); ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestViewCapacity(t *testing.T) {
	for _, test := range []struct {
		name   string
		option coherence.ViewOption
	}{
		{"entries", coherence.WithViewCapacity(1, 1024)},
		{"bytes", coherence.WithViewCapacity(10, 8)},
		{"pending", coherence.WithViewDirtyKeys(1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			p, s := startViewProxy(t)
			m, err := coherence.GetNamedMap[string, int32](s, "bounded")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			done := createView(ctx, m, aboveTen(), test.option)
			p.subscription(t, 0x14).ack(t)
			up := p.subscription(t, 0x29)
			up.ack(t)
			scan, _ := p.query(t, 0)
			if test.name == "pending" {
				up.update(t, "a", "11")
				up.update(t, "a", "12")
				up.update(t, "b", "13")
			} else {
				scan.row(t, "a", "12")
				scan.row(t, "b", "13")
			}
			if result := <-done; result.view != nil || !errors.Is(result.err, coherence.ErrViewCapacity) {
				t.Fatalf("capacity: %+v", result)
			}
		})
	}
}

func (c viewCall) key(t *testing.T, key string) {
	t.Helper()
	if !c.keysOnly {
		t.Fatal("keys-only view requested entries")
	}
	msg, err := anypb.New(wrapperspb.Bytes([]byte("\x15" + strconv.Quote(key))))
	if err != nil {
		t.Fatal(err)
	}
	if err = sendCacheResponse(c.stream, c.id, &v1.NamedCacheResponse{CacheId: 1, Message: msg}); err != nil {
		t.Fatal(err)
	}
}

func TestKeyViewBootstrap(t *testing.T) {
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedMap[string, int32](s, "keys")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	type result struct {
		view *coherence.ContinuousKeySet[string, int32]
		err  error
	}
	done := make(chan result, 1)
	go func() {
		view, e := coherence.NewContinuousKeySet(ctx, m, aboveTen(), coherence.WithViewDirtyKeys(257))
		done <- result{view, e}
	}()
	remove := p.subscription(t, 0x14)
	remove.ack(t)
	enter := p.subscription(t, 0x09)
	enter.ack(t)
	scan, _ := p.query(t, 0)
	scan.key(t, "gone")
	remove.update(t, "gone", "")
	for i := range 256 {
		enter.update(t, strconv.Itoa(i), "")
	}
	scan.ack(t)
	first, keys := p.query(t, 256)
	first.key(t, keys[0])
	first.ack(t)
	second, _ := p.query(t, 1)
	if !second.keysOnly {
		t.Fatal("repair requested values")
	}
	enter.update(t, keys[0], "")
	second.ack(t)
	last, again := p.query(t, 1)
	if again[0] != keys[0] {
		t.Fatalf("wrong restricted repair %v", again)
	}
	last.key(t, keys[0])
	select {
	case <-done:
		t.Fatal("published partial repair")
	default:
	}
	last.ack(t)
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatal(r.err)
		}
		defer r.view.Close()
		got, e := r.view.Snapshot()
		if e != nil || len(got) != 1 || got[0] != keys[0] || r.view.Status().Bytes != len(keys[0])+3 {
			t.Fatalf("%v %v %+v", got, e, r.view.Status())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func TestKeyViewIsolation(t *testing.T) {
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedMap[string, int32](s, "siblings")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	values := createView(ctx, m, aboveTen())
	_, _, scan := p.scan(t)
	scan.row(t, "a", "12")
	scan.ack(t)
	r := <-values
	if r.err != nil {
		t.Fatal(r.err)
	}
	defer r.view.Close()
	open := func(reject bool) {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			keys, e := coherence.NewContinuousKeySet(ctx, m, aboveTen())
			if keys != nil {
				keys.Close()
			}
			done <- e
		}()
		p.subscription(t, 0x14).ack(t)
		p.subscription(t, 0x09).ack(t)
		q, _ := p.query(t, 0)
		q.key(t, "b")
		if reject {
			q.reject(t)
		} else {
			q.ack(t)
		}
		select {
		case e := <-done:
			if (e != nil) != reject || errors.Is(e, context.DeadlineExceeded) {
				t.Fatalf("reject %v: %v", reject, e)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if got, e := r.view.Snapshot(); e != nil || !maps.Equal(got, map[string]int32{"a": 12}) {
			t.Fatalf("sibling %v %v", got, e)
		}
	}
	open(true)
	open(false)
}
