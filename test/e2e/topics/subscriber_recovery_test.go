/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package topics

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	"google.golang.org/protobuf/proto"
)

func TestSubscriberRedelivery(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	const name = "go-group-recovery"
	owner, topic := getSessionAndTopic[string](g, name)
	defer owner.Close()
	g.Expect(topic.CreateSubscriberGroup(ctx, "durable")).To(gomega.Succeed())
	pub, err := topic.CreatePublisher(ctx)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	for _, message := range []string{"first", "second"} {
		_, err = pub.Publish(ctx, message)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	open := func() (coherence.Subscriber[string], *coherence.Session) {
		s, handle := getSessionAndTopic[string](g, name)
		t.Cleanup(s.Close)
		sub, e := handle.CreateSubscriber(ctx, subscriber.InSubscriberGroup("durable"), subscriber.WithMaxMessages(1))
		g.Expect(e).NotTo(gomega.HaveOccurred())
		return sub, s
	}
	read := func(sub coherence.Subscriber[string], expected string) *subscriber.ReceiveResponse[string] {
		for {
			values, e := sub.Receive(ctx)
			g.Expect(e).NotTo(gomega.HaveOccurred())
			if len(values) > 0 {
				g.Expect(values).To(gomega.HaveLen(1))
				g.Expect(values[0].Value).To(gomega.HaveValue(gomega.Equal(expected)))
				return values[0]
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	sub, s := open()
	peek, err := sub.Peek(ctx)
	g.Expect(errors.Is(err, coherence.ErrPeekUnsupported)).To(gomega.BeTrue())
	g.Expect(peek).To(gomega.BeEmpty())
	first := read(sub, "first")
	_, err = sub.Commit(ctx, first.Channel, first.Position)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	second := read(sub, "second")
	s.Close()
	again, _ := open()
	redelivered := read(again, "second")
	g.Expect(redelivered.Channel).To(gomega.Equal(second.Channel))
	g.Expect(proto.Equal(second.Position, redelivered.Position)).To(gomega.BeTrue())
	_, err = again.Commit(ctx, redelivered.Channel, redelivered.Position)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(again.Close(ctx)).To(gomega.Succeed())
	g.Expect(pub.Close(ctx)).To(gomega.Succeed())
	g.Expect(topic.Destroy(ctx)).To(gomega.Succeed())
}
