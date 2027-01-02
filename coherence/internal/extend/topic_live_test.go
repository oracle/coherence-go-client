/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/publisher"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	"github.com/oracle/coherence-go-client/v2/coherence/topic"
	"google.golang.org/protobuf/proto"
)

func TestJavaTopics(t *testing.T) {
	jar := os.Getenv("EXTEND_COHERENCE_JAR")
	if jar == "" {
		t.Skip("set EXTEND_COHERENCE_JAR to the stock CE core JAR")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	addr, verify := startInteractivePeer(t, ctx, jar, "TopicPeer")
	open := func() *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithAddress(addr.String()), coherence.WithPOFMessaging(), coherence.WithRequestTimeout(10*time.Second))
		check(t, err)
		t.Cleanup(s.Close)
		return s
	}
	s, other := open(), open()
	cache, err := coherence.GetNamedCache[string, int64](s, "alongside")
	check(t, err)
	_, err = cache.Put(ctx, "active", 73)
	check(t, err)
	if s.Capabilities().TopicServiceVersion != 0 {
		t.Fatal("topics inferred from cache")
	}
	if _, err = coherence.GetNamedQueue[int64](ctx, s, "queue", coherence.Queue); !errors.Is(err, coherence.ErrUnsupportedOperation) {
		t.Fatalf("unexpected Extend queue support: %v", err)
	}
	observed, err := coherence.CreateSubscriber[int64](ctx, s, "from-java", subscriber.InSubscriberGroup("go"))
	check(t, err)
	if c := s.Capabilities(); c.NamedTopicVersion != 1 || c.TopicServiceVersion != 1 || c.NamedCacheVersion != 13 {
		t.Fatalf("unexpected negotiation: %+v", c)
	}
	rows, err := coherence.ReceiveWait(ctx, observed)
	check(t, err)
	if len(rows) != 1 || *rows[0].Value != 9007199254740997 || rows[0].Channel != 1 || rows[0].Timestamp.IsZero() {
		t.Fatalf("Java message: %v", rows)
	}
	heads, err := coherence.SubscriberHeads(ctx, observed, 0, 1, 2)
	check(t, err)
	if len(heads) != 1 || heads[1] == nil {
		t.Fatalf("expected one populated channel, got %v", heads)
	}
	all, err := coherence.SubscriberHeads(ctx, observed)
	check(t, err)
	if len(all) != 1 || !proto.Equal(all[1], heads[1]) {
		t.Fatal("head identity changed")
	}
	if _, err = coherence.Seek(ctx, observed, 1, rows[0].Position); !errors.Is(err, coherence.ErrUnsupportedOperation) {
		t.Fatalf("unverified seek: %v", err)
	}
	check(t, coherence.SubscriberHeartbeat(ctx, observed))
	t.Log("subscriber heads skip unpopulated channels and unverified seek leaves subscriber live")
	// Local close can precede the proxy's departure on the topic service.
	// A late departure can invalidate the next subscriber's fresh receipt.
	check(t, observed.Close(ctx))
	if _, err = observed.Commit(ctx, 1, rows[0].Position); !errors.Is(err, coherence.ErrSubscriberClosed) {
		t.Fatalf("closed commit: %v", err)
	}
	verify("closed", false)
	retry, err := coherence.CreateSubscriber[int64](ctx, s, "from-java", subscriber.InSubscriberGroup("go"))
	check(t, err)
	again, err := coherence.ReceiveWait(ctx, retry)
	check(t, err)
	if len(again) != 1 || *again[0].Value != *rows[0].Value || again[0].Channel != 1 || !proto.Equal(rows[0].Position, again[0].Position) {
		t.Fatal("uncommitted delivery lost its position")
	}
	if _, err = retry.Commit(ctx, 0, again[0].Position); !errors.Is(err, coherence.ErrCommitRejected) {
		t.Fatalf("wrong channel: %v", err)
	}
	committed, err := retry.Commit(ctx, 1, again[0].Position)
	check(t, err)
	if !proto.Equal(committed.Position, again[0].Position) || committed.Channel != 1 {
		t.Fatal("commit changed identity")
	}
	ok, err := coherence.IsPositionCommitted(ctx, retry, 1, committed.Position)
	check(t, err)
	last, err := coherence.LastCommitted(ctx, retry)
	check(t, err)
	if !ok || !proto.Equal(last[1], committed.Position) {
		t.Fatal("server did not confirm commit")
	}
	check(t, coherence.SubscriberHeartbeat(ctx, retry))
	check(t, retry.Close(ctx))
	verify("closed", false)
	fresh, err := coherence.CreateSubscriber[int64](ctx, s, "from-java", subscriber.InSubscriberGroup("go"))
	check(t, err)
	empty, err := fresh.Receive(ctx)
	check(t, err)
	if len(empty) != 0 {
		t.Fatal("committed row redelivered")
	}
	check(t, fresh.Close(ctx))
	verify("closed", false)
	t.Log("Java to Go verified wide value, exact channel and position, uncommitted redelivery and committed restart")

	out, err := coherence.GetNamedTopic[int64](ctx, s, "from-go", topic.WithChannelCount(3))
	check(t, err)
	count, err := coherence.ChannelCount(ctx, out)
	check(t, err)
	if count != 3 {
		t.Fatal(count)
	}
	check(t, out.CreateSubscriberGroup(ctx, "transfer"))
	groups, err := coherence.SubscriberGroups(ctx, out)
	check(t, err)
	if !slices.Contains(groups, "transfer") || !slices.Contains(groups, "java") {
		t.Fatal(groups)
	}
	first, err := out.CreateSubscriber(ctx, subscriber.InSubscriberGroup("transfer"), subscriber.WithMaxMessages(4))
	check(t, err)
	waitOwned(t, ctx, first, 3)
	pub, err := out.CreatePublisher(ctx, publisher.WithChannelCount(3), publisher.WithRoundRobinOrdering())
	check(t, err)
	before, stop := context.WithCancel(ctx)
	stop()
	if _, err = pub.Publish(before, 13); !errors.Is(err, context.Canceled) || errors.Is(err, coherence.ErrUncertainMutation) {
		t.Fatalf("pre-cancel: %v", err)
	}
	batch := []int64{9007199254740993, 9007199254740995}
	status, err := coherence.PublishBatch(ctx, pub, batch)
	check(t, err)
	if len(status) != 2 || status[0].PublishedChannel != 1 || status[1].PublishedChannel != 1 {
		t.Fatal("wrong publish results")
	}
	var received []*subscriber.ReceiveResponse[int64]
	for len(received) < 2 {
		part, err := coherence.ReceiveWait(ctx, first)
		check(t, err)
		received = append(received, part...)
	}
	if len(received) != len(batch) {
		t.Fatalf("received %d rows for %d values", len(received), len(batch))
	}
	for i, row := range received {
		if row.Channel != 1 || *row.Value != batch[i] || !proto.Equal(row.Position, status[i].Position) {
			t.Fatalf("batch mismatch at %d", i)
		}
	}
	remaining, err := coherence.RemainingMessages(ctx, out, "transfer", 1)
	check(t, err)
	if remaining != 2 {
		t.Fatal(remaining)
	}
	// Complete the independent Java group's read and commit before we
	// start closing connections. On stock 26.10, PagedTopicCaches
	// initialization can stall against connection-close processing.
	verify("read", false)
	check(t, pub.Close(ctx))
	verify("closed", false)
	verifyReassignment(t, ctx, first, other, received)
	check(t, out.DestroySubscriberGroup(ctx, "transfer"))
	check(t, out.Close(ctx))
	if _, err = out.CreatePublisher(ctx); !errors.Is(err, coherence.ErrTopicDestroyedOrReleased) {
		t.Fatalf("retired topic: %v", err)
	}
	v, err := cache.Get(ctx, "active")
	check(t, err)
	if v == nil || *v != 73 || s.Capabilities().ExtendGeneration != 1 {
		t.Fatal("cache channel was disturbed")
	}
	verifyAnonymous(t, ctx, s, other)
	verifyCanceledOffer(t, ctx, s, addr.String())
	// Drain the fixture's clients before the final independent readback
	// and JVM shutdown. Cleanup above also covers early test failures.
	s.Close()
	other.Close()
	verify("topics", true)
	t.Log("Go to Java verified ordered POF offer, independent group readback and cache isolation")
}

func waitOwned(t *testing.T, ctx context.Context, sub coherence.Subscriber[int64], n int) []int32 {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		ch, err := coherence.OwnedChannels(ctx, sub)
		check(t, err)
		if len(ch) == n {
			return ch
		}
		if time.Now().After(deadline) {
			t.Fatalf("wanted %d channels, owned %v", n, ch)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func verifyReassignment(t *testing.T, ctx context.Context, first coherence.Subscriber[int64], other *coherence.Session, rows []*subscriber.ReceiveResponse[int64]) {
	t.Helper()
	second, err := coherence.CreateSubscriber[int64](ctx, other, "from-go", subscriber.InSubscriberGroup("transfer"), subscriber.WithChannels([]int32{1}), subscriber.WithMaxMessages(4))
	check(t, err)
	if owners := waitOwned(t, ctx, second, 1); owners[0] != 1 {
		t.Fatalf("second owner: %v", owners)
	}
	if owners := waitOwned(t, ctx, first, 2); slices.Contains(owners, int32(1)) {
		t.Fatalf("first kept lost channel: %v", owners)
	}
	if _, err = coherence.SubscriberHeads(ctx, first, 1); !errors.Is(err, coherence.ErrChannelNotAllocated) {
		t.Fatalf("stale owner heads: %v", err)
	}
	if _, err = first.Commit(ctx, 1, rows[1].Position); !errors.Is(err, coherence.ErrChannelNotAllocated) {
		t.Fatalf("stale owner commit: %v", err)
	}
	var after []*subscriber.ReceiveResponse[int64]
	for len(after) < 2 {
		part, err := coherence.ReceiveWait(ctx, second)
		check(t, err)
		after = append(after, part...)
	}
	for i, row := range after {
		if row.Channel != 1 || !proto.Equal(row.Position, rows[i].Position) || *row.Value != *rows[i].Value {
			t.Fatal("wrong redelivery on reassignment")
		}
	}
	_, err = second.Commit(ctx, 1, after[1].Position)
	check(t, err)
	check(t, second.Close(ctx))
	waitOwned(t, ctx, first, 3)
	if _, err = first.Commit(ctx, 1, rows[1].Position); !errors.Is(err, coherence.ErrCommitRejected) {
		t.Fatalf("stale position after reallocation: %v", err)
	}
	check(t, first.Close(ctx))
	t.Log("durable group reassigned channel 1, redelivered both positions and fenced stale owner after loss and return")
}

func verifyAnonymous(t *testing.T, ctx context.Context, s, other *coherence.Session) {
	t.Helper()
	temp, err := coherence.GetNamedTopic[int64](ctx, s, "ephemeral")
	check(t, err)
	observer, err := coherence.GetNamedTopic[int64](ctx, other, "ephemeral")
	check(t, err)
	destroyed := make(chan struct{}, 1)
	check(t, observer.AddLifecycleListener(coherence.NewTopicLifecycleListener[int64]().OnDestroyed(func(coherence.TopicLifecycleEvent[int64]) { destroyed <- struct{}{} })))
	anonymous, err := temp.CreateSubscriber(ctx, subscriber.WithAutoCommit())
	check(t, err)
	empty, err := anonymous.Receive(ctx)
	check(t, err)
	if len(empty) != 0 {
		t.Fatal(empty)
	}
	pub, err := coherence.CreatePublisher[int64](ctx, s, "ephemeral")
	check(t, err)
	status, err := pub.Publish(ctx, 9007199254740999)
	check(t, err)
	heads, err := coherence.SubscriberHeads(ctx, anonymous)
	check(t, err)
	if len(heads) != 1 || heads[status.PublishedChannel] == nil {
		t.Fatalf("anonymous heads: %v", heads)
	}
	rows, err := coherence.ReceiveWait(ctx, anonymous)
	check(t, err)
	if len(rows) != 1 || *rows[0].Value != 9007199254740999 || rows[0].Channel != status.PublishedChannel || !proto.Equal(rows[0].Position, status.Position) {
		t.Fatal("anonymous delivery")
	}
	check(t, temp.Destroy(ctx))
	select {
	case <-destroyed:
	case <-time.After(5 * time.Second):
		t.Fatal("no remote topic destruction")
	}
	if _, err = observer.CreatePublisher(ctx); !errors.Is(err, coherence.ErrTopicDestroyedOrReleased) {
		t.Fatalf("destroyed handle: %v", err)
	}
	t.Log("anonymous auto-commit and remote destruction verified independently of the service ACK")
}

// The first connection belongs to the cache session. Route only the
// subsequent publisher socket through the existing lost-confirmation relay.
func verifyCanceledOffer(t *testing.T, ctx context.Context, observer *coherence.Session, target string) {
	t.Helper()
	check(t, coherence.CreateSubscriberGroup(ctx, observer, "held", "observer"))
	sub, err := coherence.CreateSubscriber[int64](ctx, observer, "held", subscriber.InSubscriberGroup("observer"), subscriber.WithAutoCommit())
	check(t, err)
	waitOwned(t, ctx, sub, 3)
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer func() { _ = l.Close() }()
	cacheDone := relayPrimary(ctx, l, target)
	s, err := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithAddress(l.Addr().String()), coherence.WithPOFMessaging())
	check(t, err)
	defer s.Close()
	hold, held, done, release := holdReply(ctx, l, target)
	defer release()
	pub, err := coherence.CreatePublisher[int64](ctx, s, "held", publisher.WithChannelCount(3))
	check(t, err)
	hold.Store(true)
	pending, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() { _, e := pub.Publish(pending, 71); result <- e }()
	select {
	case <-held:
	case e := <-result:
		t.Fatalf("early publish: %v", e)
	case <-time.After(5 * time.Second):
		t.Fatal("no held response")
	}
	rows, err := coherence.ReceiveWait(ctx, sub)
	check(t, err)
	if len(rows) != 1 || *rows[0].Value != 71 {
		t.Fatal("missing applied offer")
	}
	cancel()
	select {
	case e := <-result:
		if !errors.Is(e, context.Canceled) || !errors.Is(e, coherence.ErrUncertainMutation) {
			t.Fatalf("missing uncertainty: %v", e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("publish did not cancel")
	}
	select {
	case e := <-done:
		check(t, e)
	case <-time.After(3 * time.Second):
		t.Fatal("publisher connection still open")
	}
	empty, err := sub.Receive(ctx)
	check(t, err)
	if len(empty) != 0 {
		t.Fatal("unexpected replay")
	}
	cache, err := coherence.GetNamedCache[string, int64](s, "alongside")
	check(t, err)
	v, err := cache.Get(ctx, "active")
	check(t, err)
	if v == nil || *v != 73 || s.Capabilities().ExtendGeneration != 1 {
		t.Fatal("cache lost on canceled publish")
	}
	s.Close()
	select {
	case e := <-cacheDone:
		check(t, e)
	case <-time.After(3 * time.Second):
		t.Fatal("cache connection still open")
	}
	check(t, sub.Close(ctx))
	t.Log("canceled applied publish is uncertain, no replay, independent subscriber and original cache verified")
}

// relayPrimary transparently forwards the initial cache connection.
func relayPrimary(ctx context.Context, l net.Listener, target string) <-chan error {
	return relayTopic(ctx, l, target, func(dst, src net.Conn) { _, _ = io.Copy(dst, src) })
}

func relayTopic(ctx context.Context, l net.Listener, target string, forward func(net.Conn, net.Conn)) <-chan error {
	cacheDone := make(chan error, 1)
	go func() {
		down, e := l.Accept()
		if e != nil {
			cacheDone <- e
			return
		}
		defer func() { _ = down.Close() }()
		up, e := new(net.Dialer).DialContext(ctx, "tcp", target)
		if e != nil {
			cacheDone <- e
			return
		}
		defer func() { _ = up.Close() }()
		sent := make(chan struct{})
		go func() { forward(down, up); close(sent) }()
		_, e = io.Copy(up, down)
		_ = up.Close()
		<-sent
		cacheDone <- e
	}()
	return cacheDone
}
