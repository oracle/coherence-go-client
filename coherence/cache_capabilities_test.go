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
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func capabilitySession(t *testing.T, version int32, peer byte) (*Session, <-chan listenerCall) {
	t.Helper()
	var streams atomic.Int32
	return scriptedSession(t, "v1", false, func() *pb.InitResponse {
		if streams.Add(1) == 1 {
			return expiryInit(1)
		}
		header := expiryInit(peer)
		header.ProtocolVersion = version
		return header
	}, WithVerifiedV1Expiry(VerifiedV1Expiry{ProxyMemberUUID: strings.Repeat("01", 32), Bulk: true, Conditional: true}), WithGuardedCacheOperations())
}

func capabilityFixture(t *testing.T) (NamedCache[string, string], <-chan listenerCall) {
	t.Helper()
	s, calls := capabilitySession(t, 4, 1)
	m, err := GetNamedCache[string, string](s, "effective")
	if err != nil {
		t.Fatal(err)
	}
	return m, calls
}

func reportCall(t *testing.T, calls <-chan listenerCall, ids ...uint32) listenerCall {
	t.Helper()
	c := receiveListener(t, calls)
	var req pb.CacheCapabilitiesRequest
	if c.request != pb.NamedCacheRequestType_CacheCapabilities || c.cacheID != 1 || c.payload.UnmarshalTo(&req) != nil || !slices.Equal(req.Operations, ids) {
		t.Fatal("invalid probe", c.request, &req)
	}
	return c
}

func controlPayload(t *testing.T, c listenerCall, id int32, data proto.Message) {
	t.Helper()
	payload, err := anypb.New(data)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := anypb.New(&pb.NamedCacheResponse{CacheId: id, Message: payload})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.respond(&pb.ProxyResponse{Response: &pb.ProxyResponse_Message{Message: msg}}); err != nil {
		t.Fatal(err)
	}
}

func capabilityResult(id uint32, b byte) *pb.CacheCapability {
	return &pb.CacheCapability{Operation: id, State: pb.CacheCapability_SUPPORTED, Guard: bytes.Repeat([]byte{b}, 16)}
}

func admitOperation(t *testing.T, calls <-chan listenerCall, op uint32, b byte) listenerCall {
	t.Helper()
	c := reportCall(t, calls, op)
	r := capabilityResult(op, b)
	controlPayload(t, c, 1, &pb.CacheCapabilitiesResponse{Results: []*pb.CacheCapability{r}})
	select {
	case <-calls:
		t.Fatal("operation before Complete")
	default:
	}
	c.send(t, "ack")
	next := receiveListener(t, calls)
	var g pb.GuardedCacheRequest
	if next.cacheID != 1 || next.request != pb.NamedCacheRequestType_ExecuteGuarded || next.payload.UnmarshalTo(&g) != nil ||
		g.Operation != op || !bytes.Equal(g.Guard, r.Guard) || g.Message == nil {
		t.Fatal("invalid guarded call", next.request, &g)
	}
	next.payload = g.Message
	return next
}

func TestCapabilitySnapshot(t *testing.T) {
	m, calls := capabilityFixture(t)
	ctx := t.Context()
	session := m.getBaseClient().session
	before := session.Capabilities()
	for _, ids := range [][]CacheOperation{nil, {0}, {1, 1}, make([]CacheOperation, 33)} {
		if r, e := ProbeCacheCapabilities(ctx, m, ids...); e == nil || r != nil {
			t.Fatal("accepted invalid operations", ids)
		}
	}
	ids := []CacheOperation{1, 2, 3, 4, 5, 0xffffffff}
	var results []CacheCapability
	done := runListenerOp(func() error { var e error; results, e = ProbeCacheCapabilities(ctx, m, ids...); return e })
	c := reportCall(t, calls, 1, 2, 3, 4, 5, 0xffffffff)
	ids[0] = 2
	controlPayload(t, c, 1, &pb.CacheCapabilitiesResponse{Results: []*pb.CacheCapability{
		capabilityResult(1, 2), {Operation: 2, State: pb.CacheCapability_UNAVAILABLE}, {Operation: 3}, capabilityResult(4, 1), {Operation: 5, State: pb.CacheCapability_UNSUPPORTED}, {Operation: 0xffffffff},
	}})
	select {
	case <-done:
		t.Fatal("published partial report")
	default:
	}
	c.send(t, "ack")
	requireListenerSuccess(t, done)
	if len(results) != 6 || session.Capabilities() != before {
		t.Fatal(results)
	}
	for i, state := range []CapabilityState{CapabilitySupported, CapabilityUnavailable, CapabilityUnknown, CapabilitySupported, CapabilityUnsupported, CapabilityUnknown} {
		r := results[i]
		if r.Effective != state || r.CacheServiceVersion != 4 || r.ClientSupported != (i < 4) || r.ProtocolSupported != (i < 4) || r.DeploymentAllowed != (i < 4) || r.Transport != TransportGRPC {
			t.Fatal(r)
		}
	}
	if results[0].Operation != 1 || results[5].Operation != 0xffffffff {
		t.Fatal("lost request identity")
	}
}

func TestCapabilityMalformed(t *testing.T) {
	m, calls := capabilityFixture(t)
	for _, fault := range []string{"missing", "extra", "duplicate", "order", "unknown state", "negative state", "short", "long", "unknown guard", "unsupported guard", "unavailable guard", "wrong wrapper", "zero cache", "other cache", "multiple", "wrong complete", "early complete", "error after data", "destroy"} {
		t.Run(fault, func(t *testing.T) {
			done := runListenerOp(func() error {
				r, err := ProbeCacheCapabilities(t.Context(), m, 1, 2)
				if r != nil {
					return nil
				}
				return err
			})
			c := reportCall(t, calls, 1, 2)
			a, b := capabilityResult(1, 7), capabilityResult(2, 8)
			results := []*pb.CacheCapability{a, b}
			id := int32(1)
			switch fault {
			case "missing":
				results = results[:1]
			case "extra":
				results = append(results, capabilityResult(3, 9))
			case "duplicate":
				b.Operation = 1
			case "order":
				slices.Reverse(results)
			case "unknown state":
				a.State = 4
				a.Guard = nil
			case "negative state":
				a.State = -1
				a.Guard = nil
			case "short":
				b.Guard = b.Guard[:15]
			case "long":
				b.Guard = append(b.Guard, 0)
			case "unknown guard":
				b.State = pb.CacheCapability_UNKNOWN
			case "unsupported guard":
				b.State = pb.CacheCapability_UNSUPPORTED
			case "unavailable guard":
				b.State = pb.CacheCapability_UNAVAILABLE
			case "zero cache":
				id = 0
			case "other cache":
				id = 42
			}
			report := &pb.CacheCapabilitiesResponse{Results: results}
			if fault != "early complete" {
				if fault == "wrong wrapper" {
					c.send(t, "prior-value")
				} else {
					controlPayload(t, c, id, report)
				}
			}
			switch fault {
			case "multiple":
				controlPayload(t, c, id, report)
			case "wrong complete":
				c.send(t, "unrelated")
			case "error after data":
				c.send(t, "reject")
			case "destroy":
				c.send(t, "destroyed")
			default:
				_ = c.reply("ack")
			}
			if e := receiveListener(t, done); e == nil {
				t.Fatal("published invalid report")
			}
		})
	}
}

func TestCapabilityOlder(t *testing.T) {
	for _, version := range []int32{0, 1, 2, 3} {
		var s *Session
		var calls <-chan listenerCall
		if version == 0 {
			s, calls = scriptedSession(t, "v0", false, nil, WithGuardedCacheOperations())
		} else {
			s, calls = capabilitySession(t, version, 1)
		}
		cache, e := GetNamedCache[string, string](s, "older")
		if e != nil {
			t.Fatal(e)
		}
		report, e := ProbeCacheCapabilities(t.Context(), cache, 1, 4, 5)
		if e != nil || len(report) != 3 || report[0].ProtocolSupported != (version >= 3) || report[1].ProtocolSupported != (version >= 2) || report[2].ClientSupported {
			t.Fatal(version, e, report)
		}
		for _, r := range report {
			if r.Effective != CapabilityUnknown || r.CacheServiceVersion != version {
				t.Fatal(r)
			}
		}
		if e = cache.PutAllWithExpiry(t.Context(), map[string]string{"x": "y"}, ExpiryNever); !errors.Is(e, ErrUnsupportedOperation) {
			t.Fatal(version, e)
		}
		if version > 0 {
			done := runListenerOp(func() error { return cache.PutAll(t.Context(), map[string]string{"x": "y"}) })
			c := receiveListener(t, calls)
			if c.request != pb.NamedCacheRequestType_PutAll {
				t.Fatal("changed ordinary operation", c.request)
			}
			c.send(t, "ack")
			requireListenerSuccess(t, done)
		}
		s.Close()
	}
}

func TestCapabilityWrites(t *testing.T) {
	m, calls := capabilityFixture(t)
	ctx := t.Context()
	for i, ttl := range []time.Duration{2 * time.Second, ExpiryNever} {
		done := runListenerOp(func() error { return m.PutAllWithExpiry(ctx, map[string]string{"k": "v"}, ttl) })
		c := admitOperation(t, calls, 2, byte(i+1))
		var bulk pb.PutAllRequest
		if c.payload.UnmarshalTo(&bulk) != nil || bulk.GetTtl() != ttl.Milliseconds() || len(bulk.Entries) != 1 || string(bulk.Entries[0].Key) != "\x15\"k\"" || string(bulk.Entries[0].Value) != "\x15\"v\"" {
			t.Fatal(&bulk)
		}
		c.send(t, "ack")
		requireListenerSuccess(t, done)
		done = runListenerOp(func() error {
			v, e := m.PutIfAbsentWithExpiry(ctx, "k", "v", ttl)
			if e == nil && (v == nil || *v != "prior") {
				return errors.New("wrong prior value")
			}
			return e
		})
		c = admitOperation(t, calls, 3, byte(i+4))
		var put pb.PutRequest
		if c.payload.UnmarshalTo(&put) != nil || put.GetTtl() != ttl.Milliseconds() || !bytes.Equal(put.Key, bulk.Entries[0].Key) || !bytes.Equal(put.Value, bulk.Entries[0].Value) {
			t.Fatal(&put)
		}
		controlPayload(t, c, 0, wrapperspb.Bytes([]byte("\x15\"prior\"")))
		c.send(t, "ack")
		requireListenerSuccess(t, done)
	}
}

func TestCapabilityPolicy(t *testing.T) {
	s, _ := capabilitySession(t, 4, 2)
	m, err := GetNamedCache[string, string](s, "different-route")
	if err != nil {
		t.Fatal(err)
	}
	if err = m.PutAllWithExpiry(t.Context(), map[string]string{"k": "v"}, ExpiryNever); !errors.Is(err, ErrBulkExpiryUnsupported) {
		t.Fatal(err)
	}
	if _, err = m.PutIfAbsentWithExpiry(t.Context(), "k", "v", ExpiryNever); !errors.Is(err, ErrConditionalExpiryUnsupported) {
		t.Fatal(err)
	}
}

func TestCapabilityOwnerChanges(t *testing.T) {
	m, calls := capabilityFixture(t)
	put := func(ctx context.Context) error {
		return m.PutAllWithExpiry(ctx, map[string]string{"k": "v"}, ExpiryNever)
	}
	for _, state := range []pb.CacheCapability_State{pb.CacheCapability_UNKNOWN, pb.CacheCapability_UNAVAILABLE, pb.CacheCapability_UNSUPPORTED} {
		done := runListenerOp(func() error { return put(t.Context()) })
		c := reportCall(t, calls, 2)
		controlPayload(t, c, 1, &pb.CacheCapabilitiesResponse{Results: []*pb.CacheCapability{{Operation: 2, State: state}}})
		c.send(t, "ack")
		var denied *CapabilityError
		e := receiveListener(t, done)
		if !errors.As(e, &denied) || denied.Operation != 2 || denied.State != CapabilityState(state) || errors.Is(e, ErrUncertainMutation) {
			t.Fatal(e)
		}
	}
	for i, stage := range []string{"cancel probe", "stale", "cancel write", "recovered"} {
		ctx, cancel := context.WithCancel(t.Context())
		done := runListenerOp(func() error { return put(ctx) })
		if stage == "cancel probe" {
			reportCall(t, calls, 2)
			cancel()
		} else {
			c := admitOperation(t, calls, 2, byte(i))
			switch stage {
			case "stale":
				c.send(t, "reject")
			case "cancel write":
				cancel()
			default:
				c.send(t, "ack")
			}
		}
		e := receiveListener(t, done)
		cancel()
		if (e == nil) != (stage == "recovered") || errors.Is(e, ErrUncertainMutation) != (stage == "cancel write") || errors.Is(e, context.Canceled) != strings.HasPrefix(stage, "cancel") {
			t.Fatal(stage, e)
		}
	}
}

func TestCapabilityAggregate(t *testing.T) {
	m, calls := capabilityFixture(t)
	a, e := NewContinuousAggregation(m, filters.Always(), aggregators.Count())
	if e != nil {
		t.Fatal(e)
	}
	for _, op := range []pb.ContinuousAggregationRequest_Operation{pb.ContinuousAggregationRequest_Register, pb.ContinuousAggregationRequest_Query, pb.ContinuousAggregationRequest_Remove} {
		done := runListenerOp(func() error {
			switch op {
			case pb.ContinuousAggregationRequest_Register:
				return a.Register(t.Context())
			case pb.ContinuousAggregationRequest_Remove:
				return a.Remove(t.Context())
			}
			result, e := a.Query(t.Context())
			if e == nil && (result == nil || *result != 7) {
				return errors.New("invalid count")
			}
			return e
		})
		c := admitOperation(t, calls, 4, byte(op))
		var r pb.ContinuousAggregationRequest
		if c.payload.UnmarshalTo(&r) != nil || r.Operation != op || len(r.Filter) == 0 || len(r.Aggregator) == 0 {
			t.Fatal(&r)
		}
		if op == pb.ContinuousAggregationRequest_Query {
			controlPayload(t, c, 0, wrapperspb.Bytes([]byte("\x157")))
		}
		c.send(t, "ack")
		requireListenerSuccess(t, done)
	}
}

func TestCapabilityPages(t *testing.T) {
	s, calls := capabilitySession(t, 4, 1)
	m, e := GetNamedMap[string, int](s, "guarded-pages")
	if e != nil {
		t.Fatal(e)
	}
	q := openPages(t, m)
	ctx := t.Context()
	done := readPage(ctx, q.Next)
	c := admitOperation(t, calls, 1, 3)
	c.request = pb.NamedCacheRequestType_QueryPage
	page := firstPage(t, c)
	sendPage(t, c, 1, page)
	c.send(t, "ack")
	if r := receiveListener(t, done); r.err != nil {
		t.Fatal(r)
	}
	done = readPage(ctx, q.Replay)
	replay := admitOperation(t, calls, 1, 4)
	if !proto.Equal(replay.payload, c.payload) {
		t.Fatal("changed replay")
	}
	sendPage(t, replay, 1, page)
	replay.send(t, "ack")
	if r := receiveListener(t, done); r.err != nil {
		t.Fatal(r)
	}
	done = readPage(ctx, q.Next)
	next := admitOperation(t, calls, 1, 5)
	var op pb.QueryPageRequest
	if next.payload.UnmarshalTo(&op) != nil || !bytes.Equal(op.GetContinuation(), page.Continuation) {
		t.Fatal("wrong continuation")
	}
	page.Ordinal++
	page.Continuation = nil
	page.End = true
	sendPage(t, next, 1, page)
	next.send(t, "ack")
	release := receiveListener(t, calls)
	if !bytes.Equal(pageOp(t, release).GetReleaseQueryId(), page.QueryId) {
		t.Fatal("missing ordinary release")
	}
	release.send(t, "ack")
	if r := receiveListener(t, done); r.err != nil {
		t.Fatal(r)
	}
}

// Hold a valid report before Complete. All dedicated streams allocate cache
// ID 1, including the one opened after the original binding disappears.
func TestCapabilityLifetime(t *testing.T) {
	for _, event := range []string{"release", "truncate", "reconnect", "destroy", "close"} {
		t.Run(event, func(t *testing.T) {
			var ordinary atomic.Bool
			ordinary.Store(true)
			session, calls := scriptedSession(t, "v1", false, func() *pb.InitResponse {
				h := expiryInit(1)
				if !ordinary.Swap(false) {
					h.ProtocolVersion = 4
				}
				return h
			}, WithGuardedCacheOperations(), WithVerifiedV1Expiry(VerifiedV1Expiry{ProxyMemberUUID: strings.Repeat("01", 32), Bulk: true}))
			m, e := GetNamedCache[string, string](session, "retained")
			if e != nil {
				t.Fatal(e)
			}
			put := func(cache NamedCache[string, string]) <-chan error {
				return runListenerOp(func() error { return cache.PutAllWithExpiry(t.Context(), map[string]string{"k": "v"}, ExpiryNever) })
			}
			done := put(m)
			old := reportCall(t, calls, 2)
			controlPayload(t, old, 1, &pb.CacheCapabilitiesResponse{Results: []*pb.CacheCapability{capabilityResult(2, 1)}})
			switch event {
			case "release":
				m.Release()
			case "truncate":
				ack := runListenerOp(func() error { return m.Truncate(t.Context()) })
				c := receiveListener(t, calls)
				if c.request != pb.NamedCacheRequestType_Truncate {
					t.Fatal(c.request)
				}
				c.send(t, "ack")
				requireListenerSuccess(t, ack)
			case "reconnect":
				ordinary.Store(true)
				loseListeners(t, &session.cacheRecovery)
				settled(t, &session.cacheRecovery)
			case "destroy":
				old.send(t, "destroyed")
			case "close":
				session.Close()
			}
			e = receiveListener(t, done)
			if e == nil || errors.Is(e, ErrUncertainMutation) {
				t.Fatal("expected loss before dispatch", e)
			}
			if event == "close" || event == "destroy" {
				return
			}
			if event == "release" {
				if r, err := ProbeCacheCapabilities(t.Context(), m, 2); !errors.Is(err, ErrReleased) || r != nil {
					t.Fatal(r, err)
				}
				m, e = GetNamedCache[string, string](session, "retained")
				if e != nil {
					t.Fatal(e)
				}
			}
			done = put(m)
			admitOperation(t, calls, 2, 2).send(t, "ack")
			requireListenerSuccess(t, done)
		})
	}
}

func TestCapabilityLostConfirmation(t *testing.T) {
	m, calls := capabilityFixture(t)
	for _, fault := range []string{"wrong payload", "error after data", "wrong complete", "destroy"} {
		done := runListenerOp(func() error {
			v, e := m.PutIfAbsentWithExpiry(t.Context(), "k", "v", time.Second)
			if v != nil {
				return nil
			}
			return e
		})
		c := admitOperation(t, calls, 3, 42)
		switch fault {
		case "wrong payload":
			controlPayload(t, c, 1, wrapperspb.Bool(true))
			c.send(t, "ack")
		case "error after data":
			c.send(t, "prior-value", "reject")
		case "wrong complete":
			c.send(t, "prior-value", "unrelated")
		case "destroy":
			c.send(t, "destroyed")
		}
		if e := receiveListener(t, done); !errors.Is(e, ErrUncertainMutation) {
			t.Fatal(fault, e)
		}
	}
}
