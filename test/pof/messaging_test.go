/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/publisher"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type channelZero struct{}

func (channelZero) GetPublishHash() int32 { return 0 }

// The peer owns the v2 schema. Go registers v1 and edits only the balance.
func TestPortableMessaging(t *testing.T) {
	address := os.Getenv("GO_POF_MESSAGING")
	if address == "" {
		t.Skip("requires the native Java messaging peer")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	g := gomega.NewWithT(t)
	input := bufio.NewScanner(os.Stdin)
	ask := func(op, name string) string {
		fmt.Println("MESSAGE", op, name)
		if !input.Scan() {
			t.Fatalf("peer stopped during %s: %v", op, input.Err())
		}
		return input.Text()
	}
	open := func(registry *pof.Registry) *coherence.Session {
		s, e := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithPOFMessaging(), coherence.WithPOFRegistry(registry))
		g.Expect(e).NotTo(gomega.HaveOccurred())
		t.Cleanup(s.Close)
		g.Expect(s.GetProtocolVersion()).To(gomega.Equal(int32(1)))
		return s
	}
	session := open(accountRegistry(t, 1))
	scalars := []any{int32(1), int64(1), false, ""}
	edit := func(v any) account {
		a, ok := v.(account)
		g.Expect(ok).To(gomega.BeTrue())
		g.Expect(a.State.DataVersion()).To(gomega.Equal(int32(2)))
		g.Expect(a.Owner).To(gomega.Equal("Ada"))
		g.Expect(a.Balance).To(gomega.Equal(int64(1<<53 + 1)))
		a.Balance++
		return a
	}
	for _, kind := range []coherence.NamedQueueType{coherence.Queue, coherence.PagedQueue, coherence.Dequeue} {
		name := "go-pof-" + uuid.NewString()
		op := kind.String()
		var q coherence.NamedQueue[any]
		var err error
		if kind == coherence.Dequeue {
			op = "Deque"
			q, err = coherence.GetNamedDeQueue[any](ctx, session, name)
		} else {
			q, err = coherence.GetNamedQueue[any](ctx, session, name, kind)
		}
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(ask(op+"-send", name)).To(gomega.Equal("checked"))
		for _, expected := range scalars {
			value, e := q.PollHead(ctx)
			g.Expect(e).NotTo(gomega.HaveOccurred())
			g.Expect(value).To(gomega.HaveValue(gomega.Equal(expected)))
		}
		if kind == coherence.Queue {
			other := open(nil)
			unregistered, e := coherence.GetNamedQueue[any](ctx, other, name, kind)
			g.Expect(e).NotTo(gomega.HaveOccurred())
			_, e = unregistered.PeekHead(ctx)
			g.Expect(e).To(gomega.HaveOccurred())
			g.Expect(unregistered.Size(ctx)).To(gomega.Equal(int32(1)))
			unregistered.Release()
		}
		record, e := q.PollHead(ctx)
		g.Expect(e).NotTo(gomega.HaveOccurred())
		g.Expect(record).NotTo(gomega.BeNil())
		values := append(scalars, edit(*record))
		g.Expect(q.PollHead(ctx)).To(gomega.BeNil())
		for _, invalid := range []any{nil, struct{ Missing int }{3}, pof.RawValue{}} {
			g.Expect(q.OfferTail(ctx, invalid)).To(gomega.HaveOccurred())
		}
		g.Expect(q.IsEmpty(ctx)).To(gomega.BeTrue())
		if d, ok := q.(coherence.NamedDequeue[any]); ok {
			for i := len(values) - 1; i >= 0; i-- {
				g.Expect(d.OfferHead(ctx, values[i])).To(gomega.Succeed())
			}
		} else {
			for _, v := range values {
				g.Expect(q.OfferTail(ctx, v)).To(gomega.Succeed())
			}
		}
		g.Expect(ask(op+"-verify", name)).To(gomega.Equal("checked"))
		g.Expect(q.Destroy(ctx)).To(gomega.Succeed())
		t.Log("verified portable", op)
	}
	name := "go-pof-topic-" + uuid.NewString()
	source, e := coherence.GetNamedTopic[any](ctx, session, name)
	if strings.HasPrefix(os.Getenv("GO_POF_TEST_CE"), "14.1.2-") {
		g.Expect(status.Code(e)).To(gomega.Equal(codes.FailedPrecondition))
		return
	}
	g.Expect(e).NotTo(gomega.HaveOccurred())
	g.Expect(source.CreateSubscriberGroup(ctx, "python")).To(gomega.Succeed())
	inputPositions := strings.Fields(ask("topic-send", name))
	g.Expect(inputPositions).To(gomega.HaveLen(5))
	sub, e := source.CreateSubscriber(ctx, subscriber.InSubscriberGroup("python"), subscriber.WithMaxMessages(1))
	g.Expect(e).NotTo(gomega.HaveOccurred())
	position := func(p *topics.TopicPosition) string {
		var pp topics.PagedPosition
		g.Expect(p.GetPosition().UnmarshalTo(&pp)).To(gomega.Succeed())
		return fmt.Sprintf("%d/%d", pp.Page, pp.Offset)
	}
	var edited account
	for i, want := range inputPositions {
		rows, err := coherence.ReceiveWait(ctx, sub)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(1))
		row := rows[0]
		g.Expect(row.Channel).To(gomega.BeZero())
		g.Expect(position(row.Position)).To(gomega.Equal(want))
		if i < len(scalars) {
			g.Expect(row.Value).To(gomega.HaveValue(gomega.Equal(scalars[i])))
		} else {
			edited = edit(*row.Value)
		}
		_, err = sub.Commit(ctx, row.Channel, row.Position)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	g.Expect(sub.Close(ctx)).To(gomega.Succeed())
	g.Expect(coherence.RemainingMessages(ctx, source, "python")).To(gomega.BeZero())
	dest, e := coherence.GetNamedTopic[any](ctx, session, name+"-edits")
	g.Expect(e).NotTo(gomega.HaveOccurred())
	g.Expect(dest.CreateSubscriberGroup(ctx, "java")).To(gomega.Succeed())
	pub, e := dest.CreatePublisher(ctx, func(o *publisher.Options) { o.Ordering = channelZero{} })
	g.Expect(e).NotTo(gomega.HaveOccurred())
	_, e = coherence.PublishBatch(ctx, pub, []any{true, nil})
	g.Expect(e).To(gomega.HaveOccurred())
	g.Expect(coherence.RemainingMessages(ctx, dest, "java")).To(gomega.BeZero())
	receipts, e := coherence.PublishBatch(ctx, pub, append(scalars, edited))
	g.Expect(e).NotTo(gomega.HaveOccurred())
	outputPositions := strings.Fields(ask("topic-verify", dest.GetName()))
	g.Expect(receipts).To(gomega.HaveLen(5))
	g.Expect(outputPositions).To(gomega.HaveLen(5))
	for i, r := range receipts {
		g.Expect(r.PublishedChannel).To(gomega.BeZero())
		g.Expect(position(r.Position)).To(gomega.Equal(outputPositions[i]))
	}
	g.Expect(coherence.RemainingMessages(ctx, dest, "java")).To(gomega.BeZero())
	g.Expect(pub.Close(ctx)).To(gomega.Succeed())
	g.Expect(dest.Destroy(ctx)).To(gomega.Succeed())
	g.Expect(source.Destroy(ctx)).To(gomega.Succeed())
	t.Log("verified portable Topic")
}
