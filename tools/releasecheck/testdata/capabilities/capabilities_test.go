/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// External API fixture for an isolated CacheService 4 deployment with
// two primary owners, one proxy, and java-*, pof-* and ownerless off-* mappings.
package capabilities_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func TestCapabilities(t *testing.T) {
	address, suffix := os.Getenv("CAPABILITY_ADDRESS"), os.Getenv("CAPABILITY_SUFFIX")
	if address == "" || suffix == "" {
		t.Fatal("set CAPABILITY_ADDRESS and a unique CAPABILITY_SUFFIX")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"-"+store, func(t *testing.T) {
				t.Parallel()
				exercise(t, address, format, store+"-"+suffix+"-"+format)
			})
		}
	}
}

func exercise(t *testing.T, address, format, name string) {
	ctx := t.Context()
	options := []func(*c.SessionOptions){c.WithAddress(address), c.WithFormat(format), c.WithPlainText(), c.WithRequestTimeout(12 * time.Second)}
	observer := must(c.NewSession(ctx, options...))
	defer observer.Close()
	cache := must(c.GetNamedCache[string, string](observer, name))
	info := must(observer.GetCacheServiceInfo())
	ids := []c.CacheOperation{1, 2, 3, 4, 5, 0xffffffff}
	initial := must(c.ProbeCacheCapabilities(ctx, cache, ids...))
	if initial[1].Effective != c.CapabilitySupported || initial[1].DeploymentAllowed ||
		!errors.Is(cache.PutAllWithExpiry(ctx, map[string]string{"blocked": "x"}, c.ExpiryNever), c.ErrBulkExpiryUnsupported) {
		t.Fatal("bypassed expiry policy")
	}
	// Only these independently qualified snapshots have been approved here.
	policy := c.VerifiedV1Expiry{ProxyMemberUUID: info.ProxyMemberUUID, Bulk: true, Conditional: true}
	opts := append(options, c.WithGuardedCacheOperations(), c.WithVerifiedV1Expiry(policy))
	s := must(c.NewSession(ctx, opts...))
	defer s.Close()
	m := must(c.GetNamedCache[string, string](s, name))
	report := must(c.ProbeCacheCapabilities(ctx, m, ids...))
	for i, want := range []c.CapabilityState{c.CapabilitySupported, c.CapabilitySupported, c.CapabilitySupported, c.CapabilitySupported, c.CapabilityUnsupported, c.CapabilityUnknown} {
		r := report[i]
		if r.Operation != ids[i] || r.Effective != want || r.CacheServiceVersion != 4 || r.DeploymentAllowed != (i < 4) {
			t.Fatal(r)
		}
	}
	off := must(c.GetNamedCache[string, string](s, "off-"+name))
	for _, r := range must(c.ProbeCacheCapabilities(ctx, off, ids[:4]...)) {
		if r.Effective != c.CapabilityUnavailable {
			t.Fatal("ownerless report", r)
		}
	}
	var denial *c.CapabilityError
	if err := off.PutAllWithExpiry(ctx, map[string]string{"absent": "v"}, c.ExpiryNever); !errors.As(err, &denial) || denial.State != c.CapabilityUnavailable {
		t.Fatal("ownerless dispatch", err)
	}
	off.Release()
	if err := m.PutAllWithExpiry(ctx, map[string]string{"a": "one", "b": "two"}, c.ExpiryNever); err != nil {
		t.Fatal(err)
	}
	if v := must(m.PutIfAbsentWithExpiry(ctx, "a", "wrong", time.Second)); v == nil || *v != "one" {
		t.Fatal("prior", v)
	}
	if v := must(m.PutIfAbsentWithExpiry(ctx, "c", "three", c.ExpiryNever)); v != nil {
		t.Fatal("unexpected prior")
	}
	query := must(c.NewOrderedPages(m, nil, c.OrderedPageOptions{Target: c.OrderByKey, PageSize: 1}))
	for _, step := range []struct {
		replay bool
		key    string
	}{{false, "a"}, {true, "a"}, {false, "b"}} {
		read := query.Next
		if step.replay {
			read = query.Replay
		}
		if rows := must(read(ctx)); len(rows) != 1 || rows[0].Key != step.key {
			t.Fatal(rows)
		}
	}
	if err := query.Close(ctx); err != nil {
		t.Fatal(err)
	}
	a := must(c.NewContinuousAggregation(m, filters.Always(), aggregators.Count()))
	if err := a.Register(ctx); err != nil {
		t.Fatal(err)
	}
	if n := must(a.Query(ctx)); n == nil || *n != 3 {
		t.Fatal("count", n)
	}
	if err := a.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.PutAllWithExpiry(ctx, map[string]string{"d": "four"}, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	must(m.PutIfAbsentWithExpiry(ctx, "e", "five", 3*time.Second))
	for k, want := range map[string]string{"a": "one", "b": "two", "c": "three", "d": "four", "e": "five"} {
		if v := must(cache.Get(ctx, k)); v == nil || *v != want {
			t.Fatal("storage mismatch", k, v)
		}
	}
	time.Sleep(4 * time.Second)
	for _, k := range []string{"d", "e"} {
		if v := must(cache.Get(ctx, k)); v != nil {
			t.Fatal("missing expiration", k)
		}
	}
	if must(cache.Size(ctx)) != 3 {
		t.Fatal("never expiry")
	}
	challenge(t, opts, cache, name)
	// The initiating ACK invalidates outstanding probes immediately. The
	// later notification also invalidates probes. Drain both before testing
	// the independent release and same-name replacement below.
	truncated := make(chan struct{}, 1)
	m.AddLifecycleListener(c.NewMapLifecycleListener[string, string]().OnTruncated(
		func(c.MapLifecycleEvent[string, string]) { truncated <- struct{}{} }))
	if err := m.Truncate(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-truncated:
	case <-time.After(10 * time.Second):
		t.Fatal("missing truncate notification")
	}
	m.Release()
	if r, e := c.ProbeCacheCapabilities(ctx, m, 1); !errors.Is(e, c.ErrReleased) || r != nil {
		t.Fatal("released", r, e)
	}
	fresh := must(c.GetNamedCache[string, string](s, name))
	if must(c.ProbeCacheCapabilities(ctx, fresh, 1))[0].Effective != c.CapabilitySupported || must(fresh.Size(ctx)) != 0 || s.Capabilities().CacheServiceVersion != 1 {
		t.Fatal("ordinary stream or fresh handle")
	}
	gone := make(chan struct{}, 1)
	fresh.AddLifecycleListener(c.NewMapLifecycleListener[string, string]().OnDestroyed(
		func(c.MapLifecycleEvent[string, string]) { gone <- struct{}{} }))
	must(fresh.Put(ctx, "prior", "mapping"))
	if err := cache.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gone:
	case <-time.After(10 * time.Second):
		t.Fatal("missing peer destruction")
	}
	if r, e := c.ProbeCacheCapabilities(ctx, fresh, 1); !errors.Is(e, c.ErrDestroyed) || r != nil {
		t.Fatal("destroyed", r, e)
	}
	replacement := must(c.GetNamedCache[string, string](s, name))
	if must(c.ProbeCacheCapabilities(ctx, replacement, 2))[0].Effective != c.CapabilitySupported || must(replacement.Size(ctx)) != 0 {
		t.Fatal("cache reincarnation")
	}
	t.Log("verified v4 reports, absent owners, deployment gates, pages and replay, maintained count, TTL and never, rejected cross-stream guard, lost reply, reincarnation")
}

// This hostile test interceptor substitutes evidence from a closed stream on
// the next invocation. No application code gets access to these private bytes.
type challengeStream struct {
	grpc.ClientStream
	check *fault
	hold  int64
}
type fault struct {
	guard []byte

	writes  int
	applied chan struct{}
}

func (s *challengeStream) SendMsg(v any) error {
	req, ok := v.(*pb.ProxyRequest)
	if !ok || req.GetMessage() == nil {
		return s.ClientStream.SendMsg(v)
	}
	var msg pb.NamedCacheRequest
	if req.GetMessage().UnmarshalTo(&msg) != nil || msg.Type != pb.NamedCacheRequestType_ExecuteGuarded {
		return s.ClientStream.SendMsg(v)
	}
	var inner pb.GuardedCacheRequest
	if err := msg.Message.UnmarshalTo(&inner); err != nil {
		return err
	}
	f := s.check
	f.writes++
	switch f.writes {
	case 1:
		f.guard = inner.Guard
	case 2:
		inner.Guard = f.guard
		msg.Message = must(anypb.New(&inner))
		req.Request = &pb.ProxyRequest_Message{Message: must(anypb.New(&msg))}
	case 3:
		s.hold = req.Id
	}
	return s.ClientStream.SendMsg(v)
}
func (s *challengeStream) RecvMsg(v any) error {
	if err := s.ClientStream.RecvMsg(v); err != nil {
		return err
	}
	r, ok := v.(*pb.ProxyResponse)
	if ok && r.Id != 0 && r.Id == s.hold && r.GetComplete() != nil {
		close(s.check.applied)
		<-s.Context().Done()
		return s.Context().Err()
	}
	return nil
}

func challenge(t *testing.T, opts []func(*c.SessionOptions), cache c.NamedCache[string, string], name string) {
	ctx := t.Context()
	f := &fault{applied: make(chan struct{})}
	hook := func(ctx context.Context, d *grpc.StreamDesc, cc *grpc.ClientConn, method string, next grpc.Streamer, options ...grpc.CallOption) (grpc.ClientStream, error) {
		client, err := next(ctx, d, cc, method, options...)
		if err != nil {
			return nil, err
		}
		return &challengeStream{ClientStream: client, check: f}, nil
	}
	s := must(c.NewSession(ctx, append(opts, c.WithStreamInterceptors(hook))...))
	defer s.Close()
	m := must(c.GetNamedCache[string, string](s, name))
	put := func(ctx context.Context, value string) error {
		return m.PutAllWithExpiry(ctx, map[string]string{"challenge": value}, c.ExpiryNever)
	}
	if e := put(ctx, "original"); e != nil {
		t.Fatal(e)
	}
	if e := put(ctx, "stale"); e == nil || errors.Is(e, c.ErrUncertainMutation) {
		t.Fatal("expected definite rejection", e)
	}
	if v := must(cache.Get(ctx, "challenge")); v == nil || *v != "original" {
		t.Fatal("stale mutation")
	}
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- put(call, "applied") }()
	select {
	case <-f.applied:
	case e := <-done:
		t.Fatal(e)
	case <-time.After(15 * time.Second):
		t.Fatal("no applied write")
	}
	if v := must(cache.Get(ctx, "challenge")); v == nil || *v != "applied" {
		t.Fatal("no independent witness")
	}
	cancel()
	if e := <-done; !errors.Is(e, c.ErrUncertainMutation) || !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	must(cache.Put(ctx, "challenge", "successor"))
	if v := must(m.Get(ctx, "challenge")); v == nil || *v != "successor" || f.writes != 3 {
		t.Fatal("mutation replay")
	}
}
