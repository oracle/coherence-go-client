/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package scope

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	"github.com/oracle/coherence-go-client/v2/test/utils"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Also exercised by the two scoped TLS configurations.
func TestScopedMessaging(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s, err := utils.GetSession(coherence.WithScope("test"))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer s.Close()
	peer, err := utils.GetSession(coherence.WithScope("test"))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer peer.Close()
	q, err := coherence.GetNamedQueue[string](ctx, s, "scoped-orders", coherence.Queue)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	other, err := coherence.GetNamedQueue[string](ctx, peer, q.GetName(), coherence.Queue)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(q.OfferTail(ctx, "order")).To(gomega.Succeed())
	topic, err := coherence.GetNamedTopic[string](ctx, s, "scoped-topic")
	if os.Getenv("COHERENCE_VERSION") == "14.1.2-0-10" {
		g.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
	} else {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(coherence.ChannelCount(ctx, topic)).To(gomega.BeNumerically(">", 0))
		g.Expect(topic.Destroy(ctx)).To(gomega.Succeed())
	}
	row, err := other.PollHead(ctx)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(row).To(gomega.HaveValue(gomega.Equal("order")))
	g.Expect(q.Destroy(ctx)).To(gomega.Succeed())
}

// These sessions address the same resources with different serializers.
// Neither creating a publisher nor closing a sibling should switch formats.
func TestScopedPortableMessaging(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	native, err := utils.GetSession(coherence.WithScope("test"), coherence.WithFormat("pof"), coherence.WithPOFMessaging())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer native.Close()
	json, err := utils.GetSession(coherence.WithScope("test"))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer json.Close()
	q, err := coherence.GetNamedQueue[string](ctx, native, "scoped-portable", coherence.Queue)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	peer, err := coherence.GetNamedQueue[string](ctx, json, q.GetName(), coherence.Queue)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(q.OfferTail(ctx, "from-pof")).To(gomega.Succeed())
	g.Expect(peer.PollHead(ctx)).To(gomega.HaveValue(gomega.Equal("from-pof")))
	g.Expect(peer.OfferTail(ctx, "from-json")).To(gomega.Succeed())
	g.Expect(q.PollHead(ctx)).To(gomega.HaveValue(gomega.Equal("from-json")))
	topic, err := coherence.GetNamedTopic[string](ctx, native, "scoped-portable-topic")
	if os.Getenv("COHERENCE_VERSION") == "14.1.2-0-10" {
		g.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))
	} else {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(topic.CreateSubscriberGroup(ctx, "reader")).To(gomega.Succeed())
		pub, e := topic.CreatePublisher(ctx)
		g.Expect(e).NotTo(gomega.HaveOccurred())
		status, e := pub.Publish(ctx, "from-pof")
		g.Expect(e).NotTo(gomega.HaveOccurred())
		sub, e := coherence.CreateSubscriber[string](ctx, json, topic.GetName(), subscriber.InSubscriberGroup("reader"))
		g.Expect(e).NotTo(gomega.HaveOccurred())
		rows, e := coherence.ReceiveWait(ctx, sub)
		g.Expect(e).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(1))
		g.Expect(rows[0].Value).To(gomega.HaveValue(gomega.Equal("from-pof")))
		g.Expect(rows[0].Channel).To(gomega.Equal(status.PublishedChannel))
		g.Expect(proto.Equal(rows[0].Position, status.Position)).To(gomega.BeTrue())
		_, e = sub.Commit(ctx, rows[0].Channel, rows[0].Position)
		g.Expect(e).NotTo(gomega.HaveOccurred())
		g.Expect(sub.Close(ctx)).To(gomega.Succeed())
		g.Expect(pub.Close(ctx)).To(gomega.Succeed())
		g.Expect(topic.Destroy(ctx)).To(gomega.Succeed())
	}
	json.Close()
	g.Expect(q.OfferTail(ctx, "")).To(gomega.Succeed())
	g.Expect(q.PollHead(ctx)).To(gomega.HaveValue(gomega.Equal("")))
	g.Expect(q.Destroy(ctx)).To(gomega.Succeed())
}
