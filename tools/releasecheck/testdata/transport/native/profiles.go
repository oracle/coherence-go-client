/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	"google.golang.org/protobuf/proto"
)

// The same installed binary runs against every pinned core. The expected
// version is a test assertion, never an input to protocol selection.
func profile(ctx context.Context, s *coherence.Session, version int32) {
	service := int32(1)
	if version >= 12 {
		service = 2
	}
	before := s.Capabilities()
	require(before.MessagingVersion == 3 && before.CacheServiceVersion == service && before.NamedCacheVersion == version, "wrong negotiated profile")
	m := must(coherence.GetNamedCache[string, int32](s, "available"))
	empty := must(coherence.GetNamedMap[string, int32](s, "no-storage"))
	for _, cache := range []coherence.NamedMap[string, int32]{m, empty} {
		r := must(coherence.ProbeCacheCapabilities(ctx, cache, coherence.OperationContinuousAggregation))
		require(len(r) == 1 && r[0].Effective == coherence.CapabilityUnknown && r[0].ProtocolSupported == (version == 13), "owner support inferred")
		ready, err := cache.IsReady(ctx)
		if version == 10 {
			require(!ready && errors.Is(err, coherence.ErrUnsupportedOperation), "legacy readiness")
		} else {
			check(err)
			require(ready == (cache.Name() == "available"), "readiness not tied to storage")
		}
	}
	empty.Release()
	count := must(coherence.NewContinuousAggregation(m, filters.Always(), aggregators.Count()))
	if version == 13 {
		check(count.Register(ctx))
		equal(must(count.Query(ctx)), int64(1))
		check(count.Remove(ctx))
	} else {
		err := count.Register(ctx)
		require(errors.Is(err, coherence.ErrContinuousAggregationUnsupported) && !errors.Is(err, coherence.ErrUncertainMutation), "maintained count gate")
	}
	bundle := must(coherence.NewWriteBundler(m, 1, time.Second))
	err := bundle.PutWithExpiry(ctx, "expiring", 55, coherence.ExpiryNever)
	bundle.Close()
	if version == 10 {
		require(errors.Is(err, coherence.ErrUnsupportedOperation) && !errors.Is(err, coherence.ErrUncertainMutation) && !must(m.ContainsKey(ctx, "expiring")), "legacy bundled expiry")
	} else {
		check(err)
		equal(must(m.Get(ctx, "expiring")), int32(55))
	}
	equal(must(m.Put(ctx, "key", 43)), int32(42))
	m.Release()
	_, err = m.IsReady(ctx)
	require(errors.Is(err, coherence.ErrReleased), "released readiness")

	raw := must(coherence.GetNamedCache[string, pof.RawValue](s, "available"))
	defer raw.Release()
	null := must(pof.Encode(nil))
	must(raw.Put(ctx, "nullable", null))
	found := false
	for item := range raw.KeySetFilter(ctx, filters.InKeySet(filters.Always(), "nullable", "absent-355")) {
		check(item.Err)
		require(!found && item.Key == "nullable", "restricted query returned a phantom key")
		found = true
	}
	value, ok, err := raw.Lookup(ctx, "nullable")
	check(err)
	require(found && ok && value != nil && bytes.Equal(value.Bytes(), null.Bytes()), "lost mapped null")
	require(s.Capabilities() == before, "provider changed on refusal")
	fmt.Printf("installed Extend 3/%d/%d readiness, count, bundled expiry and restricted null verified\n", service, version)
}

func messaging(ctx context.Context, addr string) {
	const wide int64 = 9007199254740993
	s := must(coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat("pof"),
		coherence.WithTransport(coherence.TransportExtend), coherence.WithPOFMessaging(),
		coherence.WithVerifiedExtendQueues(coherence.VerifiedExtendQueue{Name: "installed-fifo", Type: coherence.Queue})))
	defer closeSession(s)
	cache := must(coherence.GetNamedCache[string, string](s, "shared"))
	defer cache.Release()
	require(s.Capabilities().TopicServiceVersion == 0, "implicit topic service")
	sub := must(coherence.CreateSubscriber[int64](ctx, s, "installed-topic", subscriber.InSubscriberGroup("go")))
	caps := s.Capabilities()
	require(caps.TopicServiceVersion == 1 && caps.NamedTopicVersion == 1 && caps.NamedCacheVersion == 13, "topic negotiation")
	batch := must(coherence.ReceiveWait(ctx, sub))
	require(len(batch) == 1 && batch[0].Channel == 1 && batch[0].Position != nil, "unexpected delivery")
	row := batch[0]
	equal(row.Value, wide)
	heads := must(coherence.SubscriberHeads(ctx, sub, 0, 1, 2))
	require(len(heads) == 1 && heads[1] != nil, "missing populated head")
	_, err := coherence.Seek(ctx, sub, 1, row.Position)
	require(errors.Is(err, coherence.ErrUnsupportedOperation), "unverified seek")
	commit := must(sub.Commit(ctx, 1, row.Position))
	require(commit.Channel == 1 && proto.Equal(commit.Position, row.Position) && must(coherence.IsPositionCommitted(ctx, sub, 1, row.Position)), "commit identity")
	check(sub.Close(ctx))

	q := must(coherence.GetNamedQueue[int64](ctx, s, "installed-fifo", coherence.Queue))
	_, err = coherence.Append(ctx, q, wide, time.Minute)
	require(errors.Is(err, coherence.ErrQueueExpiryUnsupported), "undeclared queue expiry")
	_, err = q.IsReady(ctx)
	require(errors.Is(err, coherence.ErrUnsupportedOperation), "inferred queue readiness")
	require(must(coherence.Append(ctx, q, wide+2, 0)) == 1, "queue position")
	equal(must(q.PollHead(ctx)), wide)
	q.Release()
	_, err = coherence.GetNamedQueue[int64](ctx, s, "paged", coherence.PagedQueue)
	require(errors.Is(err, coherence.ErrUnsupportedOperation), "native paged queue")
	equal(must(cache.Get(ctx, "hello")), "mixed")
	fmt.Println("installed TopicService 1, NamedTopic 1, heads, unverified seek refusal, commit and FIFO verified")
}
