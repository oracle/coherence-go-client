/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package topics

import (
	"context"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	"google.golang.org/protobuf/proto"
)

func TestTopicInspection(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s, topic := getSessionAndTopic[string](g, "go-topic-inspect")
	defer s.Close()
	const group = "transactions"
	g.Expect(topic.CreateSubscriberGroup(ctx, group)).To(gomega.Succeed())
	pub, err := topic.CreatePublisher(ctx)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	receipts, err := coherence.PublishBatch(ctx, pub, []string{"one", "two"})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	ch := receipts[0].PublishedChannel
	g.Expect(coherence.ChannelCount(ctx, topic)).To(gomega.Equal(pub.GetChannelCount()))
	g.Expect(coherence.SubscriberGroups(ctx, topic)).To(gomega.ContainElement(group))
	g.Expect(coherence.RemainingMessages(ctx, topic, group)).To(gomega.Equal(int32(2)))
	sub, err := topic.CreateSubscriber(ctx, subscriber.InSubscriberGroup(group), subscriber.WithMaxMessages(1))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(coherence.SubscriberHeartbeat(ctx, sub)).To(gomega.Succeed())
	for i, receipt := range receipts {
		rows, e := coherence.ReceiveWait(ctx, sub)
		g.Expect(e).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(1))
		g.Expect(rows[0].Channel).To(gomega.Equal(ch))
		g.Expect(proto.Equal(rows[0].Position, receipt.Position)).To(gomega.BeTrue())
		g.Expect(coherence.OwnedChannels(ctx, sub)).To(gomega.ContainElement(ch))
		g.Expect(coherence.SubscriberHeads(ctx, sub, ch)).To(gomega.HaveKey(ch))
		g.Expect(coherence.IsPositionCommitted(ctx, sub, ch, receipt.Position)).To(gomega.BeFalse())
		_, e = sub.Commit(ctx, ch, receipt.Position)
		g.Expect(e).NotTo(gomega.HaveOccurred())
		g.Expect(coherence.IsPositionCommitted(ctx, sub, ch, receipt.Position)).To(gomega.BeTrue())
		last, e := coherence.LastCommitted(ctx, sub)
		g.Expect(e).NotTo(gomega.HaveOccurred())
		g.Expect(proto.Equal(last[ch], receipt.Position)).To(gomega.BeTrue())
		g.Expect(coherence.RemainingMessages(ctx, topic, group, ch)).To(gomega.Equal(int32(1 - i)))
	}
	seek, err := coherence.Seek(ctx, sub, ch, receipts[1].Position)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(proto.Equal(seek.SeekedTo, receipts[1].Position)).To(gomega.BeTrue())
	g.Expect(sub.Close(ctx)).To(gomega.Succeed())
	g.Expect(pub.Close(ctx)).To(gomega.Succeed())
	g.Expect(topic.Destroy(ctx)).To(gomega.Succeed())
}
