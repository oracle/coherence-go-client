/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func pageFixture(t *testing.T, version int32) (NamedMap[string, int], <-chan listenerCall) {
	t.Helper()
	var streams atomic.Int32
	s, calls := scriptedSession(t, "v1", false, func() *pb.InitResponse {
		if streams.Add(1) == 1 {
			return &pb.InitResponse{ProtocolVersion: 1}
		}
		return &pb.InitResponse{ProtocolVersion: version}
	})
	m, err := GetNamedMap[string, int](s, "ordered")
	if err != nil {
		t.Fatal(err)
	}
	return m, calls
}

func openPages(t *testing.T, m NamedMap[string, int]) *OrderedPages[string, int] {
	t.Helper()
	q, err := NewOrderedPages(m, filters.InKeySet(filters.Always(), "a", "b"), OrderedPageOptions{Target: OrderByValue, PageSize: 2, ByteLimit: 256})
	if err != nil {
		t.Fatal(err)
	}
	return q
}

type pageRead struct {
	rows []Entry[string, *int]
	err  error
}

func readPage(ctx context.Context, read func(context.Context) ([]Entry[string, *int], error)) <-chan pageRead {
	ch := make(chan pageRead, 1)
	go func() { rows, err := read(ctx); ch <- pageRead{rows, err} }()
	return ch
}

func pageOp(t *testing.T, call listenerCall) *pb.QueryPageRequest {
	t.Helper()
	var req pb.QueryPageRequest
	if call.request != pb.NamedCacheRequestType_QueryPage || call.cacheID != 1 || call.payload.UnmarshalTo(&req) != nil {
		t.Fatalf("unexpected call %v", call.request)
	}
	return &req
}

func firstPage(t *testing.T, call listenerCall) *pb.QueryPageResponse {
	t.Helper()
	def := pageOp(t, call).GetOpen()
	if len(def.GetQueryId()) != 16 || def.GetTarget() != pb.QueryPageDefinition_Value || def.RowLimit != 2 || def.ByteLimit != 256 || def.TimeoutMillis != 10000 {
		t.Fatal("invalid open", def)
	}
	return &pb.QueryPageResponse{QueryId: def.QueryId, RowLimit: 2, ByteLimit: 256, ExpiresAtMillis: 321, Continuation: bytes.Repeat([]byte{5}, 16), Entries: []*pb.BinaryKeyAndValue{{Key: []byte("\x15\"a\""), Value: []byte("\x15null")}}}
}

func sendPage(t *testing.T, call listenerCall, id int32, page *pb.QueryPageResponse) {
	t.Helper()
	body, err := anypb.New(page)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := anypb.New(&pb.NamedCacheResponse{CacheId: id, Message: body})
	if err != nil {
		t.Fatal(err)
	}
	if err = call.respond(&pb.ProxyResponse{Response: &pb.ProxyResponse_Message{Message: frame}}); err != nil {
		t.Fatal(err)
	}
}

func TestOrderedPagesLimitsAndNegotiation(t *testing.T) {
	ctx := t.Context()
	for _, version := range []int32{1, 2, 4} {
		m, _ := pageFixture(t, version)
		rows, err := openPages(t, m).Next(ctx)
		if rows != nil || err == nil || errors.Is(err, ErrUnsupportedOperation) != (version < 3) {
			t.Fatalf("version %d: %v", version, err)
		}
		if m.getBaseClient().getProtocolVersion() != 1 {
			t.Fatal("changed shared negotiation")
		}
	}
	m, _ := pageFixture(t, 3)
	opts := OrderedPageOptions{Target: OrderByKey, PageSize: 1}
	for _, bad := range []OrderedPageOptions{
		{PageSize: 1}, {Target: OrderByKey}, {Target: OrderByKey, PageSize: 1001},
		{Target: OrderByValue, PageSize: 2, ByteLimit: 255}, {Target: OrderByKey, PageSize: 2, ByteLimit: 1<<20 + 1},
		{Target: OrderByKey, PageSize: 1, Timeout: time.Microsecond}, {Target: OrderByKey, PageSize: 1, Timeout: 31 * time.Second},
		{Target: OrderByEntry, PageSize: 1},
	} {
		if _, err := NewOrderedPages(m, nil, bad); err == nil {
			t.Fatal("accepted", bad)
		}
	}
	order := OrderBy(extractors.By(extractors.Identity[int]()))
	for _, orders := range [][]QueryOrder{{{}}, {order, order}} {
		if _, err := NewOrderedPages(m, nil, opts, orders...); err == nil {
			t.Fatal("accepted invalid order")
		}
	}
	if _, err := NewOrderedPages(m, filters.InKeySet(filters.Always(), strings.Repeat("k", 65536)), opts); !errors.Is(err, ErrQueryLimit) {
		t.Fatal(err)
	}
	q := openPages(t, m)
	if _, err := q.Replay(ctx); err == nil {
		t.Fatal("replay without fetch")
	}
	if err := q.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if rows, err := q.Next(ctx); rows != nil || err != nil {
		t.Fatal("closed cursor dispatched")
	}
}

func TestOrderedPagesRejectProvisionalData(t *testing.T) {
	m, calls := pageFixture(t, 3)
	for _, fault := range []string{"id", "ordinal", "zero cache", "other cache", "expiry", "rows", "bytes", "oversize", "row count", "empty", "missing key", "missing value", "foreign", "duplicate", "bad value", "token", "end", "no payload", "two payloads", "error after data", "wrong terminal", "destroyed"} {
		t.Run(fault, func(t *testing.T) {
			q := openPages(t, m)
			done := readPage(t.Context(), q.Next)
			call := receiveListener(t, calls)
			p := firstPage(t, call)
			id := call.cacheID
			switch fault {
			case "id":
				p.QueryId[0] ^= 1
			case "ordinal":
				p.Ordinal++
			case "zero cache":
				id = 0
			case "other cache":
				id++
			case "expiry":
				p.ExpiresAtMillis = 0
			case "rows":
				p.RowLimit++
			case "bytes":
				p.ByteLimit++
			case "oversize":
				p.Entries[0].Value = []byte("\x15" + strings.Repeat(" ", 260) + "7")
			case "row count":
				p.Entries = append(p.Entries, p.Entries[0], p.Entries[0])
			case "empty":
				p.Entries = nil
			case "missing key":
				p.Entries[0].Key = nil
			case "missing value":
				p.Entries[0].Value = nil
			case "foreign":
				p.Entries[0].Key = []byte("\x15\"c\"")
			case "duplicate":
				p.Entries = append(p.Entries, p.Entries[0])
			case "bad value":
				p.Entries[0].Value = []byte("bad")
			case "token":
				p.Continuation = p.Continuation[:15]
			case "end":
				p.End = true
			}
			if fault != "no payload" {
				sendPage(t, call, id, p)
			}
			switch fault {
			case "two payloads":
				sendPage(t, call, id, p)
			case "error after data":
				call.send(t, "reject")
			case "wrong terminal":
				call.send(t, "unrelated")
			case "destroyed":
				call.send(t, "destroyed")
			default:
				call.send(t, "ack")
			}
			r := receiveListener(t, done)
			if r.err == nil || r.rows != nil {
				t.Fatalf("accepted %s: %+v", fault, r)
			}
			if rows, err := q.Next(t.Context()); rows != nil || err != nil {
				t.Fatal("retried failed cursor")
			}
		})
	}
}

func TestOrderedPagesOwnerRefusal(t *testing.T) {
	m, calls := pageFixture(t, 3)
	for _, message := range []string{"internal gRPC request failed", "FAILED_PRECONDITION: storage owner does not support ordered query pages"} {
		q := openPages(t, m)
		done := readPage(t.Context(), q.Next)
		call := receiveListener(t, calls)
		if err := call.respond(&pb.ProxyResponse{Response: &pb.ProxyResponse_Error{Error: &pb.ErrorMessage{Message: message, Error: []byte("private data")}}}); err != nil {
			t.Fatal(err)
		}
		r := receiveListener(t, done)
		if r.err == nil || r.rows != nil || !strings.Contains(r.err.Error(), message) || strings.Contains(r.err.Error(), "private") || errors.Is(r.err, ErrUnsupportedOperation) {
			t.Fatal(r)
		}
	}
}

func TestOrderedPagesReplayAndRelease(t *testing.T) {
	ctx := t.Context()
	m, calls := pageFixture(t, 3)
	for _, fault := range []string{"changed replay", "moved expiry", "same token", "release data", "valid"} {
		q := openPages(t, m)
		done := readPage(ctx, q.Next)
		call := receiveListener(t, calls)
		p := firstPage(t, call)
		sendPage(t, call, 1, p)
		select {
		case <-done:
			t.Fatal("page delivered before Complete")
		default:
		}
		call.send(t, "ack")
		if r := receiveListener(t, done); r.err != nil || len(r.rows) != 1 || r.rows[0].Value != nil {
			t.Fatal(r)
		}
		done = readPage(ctx, q.Replay)
		replay := receiveListener(t, calls)
		if !proto.Equal(call.payload, replay.payload) {
			t.Fatal("changed request")
		}
		if fault == "changed replay" {
			p.Entries[0].Value = []byte("\x157")
		}
		sendPage(t, replay, 1, p)
		replay.send(t, "ack")
		r := receiveListener(t, done)
		if fault == "changed replay" {
			if r.err == nil || r.rows != nil {
				t.Fatal("accepted changed replay")
			}
			continue
		}
		if r.err != nil || len(r.rows) != 1 {
			t.Fatal(r)
		}
		done = readPage(ctx, q.Next)
		next := receiveListener(t, calls)
		if !bytes.Equal(pageOp(t, next).GetContinuation(), p.Continuation) {
			t.Fatal("wrong token")
		}
		// A rank change may put the same key on a later page.
		p.Entries[0].Value = []byte("\x158")
		p.Ordinal++
		if fault == "moved expiry" {
			p.ExpiresAtMillis++
		}
		if fault != "same token" {
			p.End = true
			p.Continuation = nil
		}
		sendPage(t, next, 1, p)
		next.send(t, "ack")
		if fault == "valid" || fault == "release data" {
			release := receiveListener(t, calls)
			if !bytes.Equal(pageOp(t, release).GetReleaseQueryId(), p.QueryId) {
				t.Fatal("wrong release ID")
			}
			if fault == "release data" {
				release.send(t, "intermediate")
			} else {
				release.send(t, "ack")
			}
		}
		r = receiveListener(t, done)
		if fault == "valid" {
			if r.err != nil || len(r.rows) != 1 || r.rows[0].Value == nil || *r.rows[0].Value != 8 {
				t.Fatal(r)
			}
		} else if r.err == nil || r.rows != nil {
			t.Fatal("accepted", fault)
		}
		if err := q.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOrderedPagesInterrupted(t *testing.T) {
	for _, event := range []string{"cancel", "close", "gap", "truncate", "release", "shutdown"} {
		t.Run(event, func(t *testing.T) {
			m, calls := pageFixture(t, 3)
			q := openPages(t, m)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := readPage(ctx, q.Next)
			call := receiveListener(t, calls)
			sendPage(t, call, 1, firstPage(t, call))
			if _, err := q.Next(ctx); err == nil {
				t.Fatal("parallel fetch")
			}
			switch event {
			case "cancel":
				cancel()
			case "close":
				if err := q.Close(ctx); err != nil {
					t.Fatal(err)
				}
			case "gap":
				m.getBaseClient().listenerGap()
			case "truncate":
				ack := runListenerOp(func() error { return m.Truncate(ctx) })
				trunc := receiveListener(t, calls)
				if trunc.request != pb.NamedCacheRequestType_Truncate {
					t.Fatal("wrong truncate")
				}
				trunc.send(t, "ack")
				if err := receiveListener(t, ack); err != nil {
					t.Fatal(err)
				}
			case "release":
				m.Release()
			case "shutdown":
				m.getBaseClient().session.Close()
			}
			if r := receiveListener(t, done); r.err == nil || r.rows != nil {
				t.Fatal("interrupted page", r)
			}
		})
	}
}

func TestOrderedPagesFrozenAndEarlyClose(t *testing.T) {
	m, calls := pageFixture(t, 3)
	opts := OrderedPageOptions{Target: OrderByEntry, PageSize: 1, Descending: true, Timeout: 30 * time.Second}
	order := extractors.NewSafeComparator(extractors.Key[string](), true)
	selector := encodedGuard{data: encodedQueryKeys}
	q, err := NewOrderedPages(m, &selector, opts, OrderBy(order.Comparator))
	if err != nil {
		t.Fatal(err)
	}
	selector.data = "invalid"
	order.Comparator.Type = "changed"
	done := readPage(t.Context(), q.Next)
	call := receiveListener(t, calls)
	def := pageOp(t, call).GetOpen()
	if def.Target != pb.QueryPageDefinition_Entry || !def.Descending || def.TimeoutMillis != 30000 || !bytes.Contains(def.Filter, []byte("InKeySetFilter")) || !bytes.Contains(def.Comparator, []byte("ExtractorComparator")) {
		t.Fatal("unfrozen query", def)
	}
	sendPage(t, call, 1, &pb.QueryPageResponse{QueryId: def.QueryId, RowLimit: 1, ByteLimit: 1 << 20, ExpiresAtMillis: 111, Continuation: make([]byte, 16), Entries: []*pb.BinaryKeyAndValue{{Key: []byte("\x15\"a\""), Value: []byte("\x157")}}})
	call.send(t, "ack")
	if got := receiveListener(t, done); got.err != nil || len(got.rows) != 1 {
		t.Fatal(got)
	}
	closeResult := runListenerOp(func() error { return q.Close(t.Context()) })
	release := receiveListener(t, calls)
	if !bytes.Equal(pageOp(t, release).GetReleaseQueryId(), def.QueryId) {
		t.Fatal("wrong early release")
	}
	release.send(t, "ack")
	if err = receiveListener(t, closeResult); err != nil {
		t.Fatal(err)
	}
	if _, err = q.Replay(t.Context()); err == nil {
		t.Fatal("replay after release")
	}
}

func TestOrderedPagesPreCanceled(t *testing.T) {
	m, calls := pageFixture(t, 3)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if rows, err := openPages(t, m).Next(ctx); !errors.Is(err, context.Canceled) || rows != nil {
		t.Fatal(rows, err)
	}
	select {
	case <-calls:
		t.Fatal("canceled query dispatched")
	default:
	}
}
