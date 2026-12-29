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

func TestPublishPositions(t *testing.T) {
	g := gomega.NewWithT(t)
	s, topic := getSessionAndTopic[string](g, "go-publish-positions")
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	g.Expect(topic.CreateSubscriberGroup(ctx, "receipts")).To(gomega.Succeed())
	pub, err := topic.CreatePublisher(ctx)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	expected := []string{"first", "second"}
	receipts, err := coherence.PublishBatch(ctx, pub, expected)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(receipts).To(gomega.HaveLen(len(expected)))
	sub, err := topic.CreateSubscriber(ctx, subscriber.InSubscriberGroup("receipts"), subscriber.WithMaxMessages(1))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	for i, value := range expected {
		var rows []*subscriber.ReceiveResponse[string]
		for len(rows) == 0 {
			rows, err = sub.Receive(ctx)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			if len(rows) == 0 {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(20 * time.Millisecond):
				}
			}
		}
		g.Expect(rows).To(gomega.HaveLen(1))
		row := rows[0]
		g.Expect(row.Value).To(gomega.HaveValue(gomega.Equal(value)))
		g.Expect(row.Channel).To(gomega.Equal(receipts[i].PublishedChannel))
		g.Expect(proto.Equal(row.Position, receipts[i].Position)).To(gomega.BeTrue())
		_, err = sub.Commit(ctx, row.Channel, row.Position)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	g.Expect(sub.Close(ctx)).To(gomega.Succeed())
	g.Expect(pub.Close(ctx)).To(gomega.Succeed())
	g.Expect(topic.Destroy(ctx)).To(gomega.Succeed())
}
