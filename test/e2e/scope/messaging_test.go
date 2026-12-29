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
	"github.com/oracle/coherence-go-client/v2/test/utils"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
