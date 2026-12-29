/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package queues

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/test/utils"
)

func TestQueueIndexesAndExpiry(t *testing.T) {
	for _, kind := range []coherence.NamedQueueType{coherence.Queue, coherence.PagedQueue, coherence.Dequeue} {
		t.Run(kind.String(), func(t *testing.T) {
			g := gomega.NewWithT(t)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			session, err := utils.GetSession()
			g.Expect(err).NotTo(gomega.HaveOccurred())
			defer session.Close()
			q := getQueue[string](g, session, "ttl-"+kind.String(), kind)
			g.Expect(q.Clear(ctx)).To(gomega.Succeed())
			for _, d := range []time.Duration{time.Nanosecond, -2 * time.Millisecond, time.Millisecond + 1} {
				_, err = coherence.Append(ctx, q, "bad", d)
				g.Expect(err).To(gomega.HaveOccurred())
			}
			index, err := coherence.Append(ctx, q, "permanent", 0)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			const expiry = 3 * time.Second
			next, err := coherence.Append(ctx, q, "transient", expiry)
			if os.Getenv("COHERENCE_VERSION") == "14.1.2-0-10" {
				g.Expect(err).To(gomega.MatchError(coherence.ErrQueueExpiryUnsupported))
				if kind == coherence.Dequeue {
					_, err = coherence.Prepend(ctx, q.(coherence.NamedDequeue[string]), "front", expiry)
					g.Expect(err).To(gomega.MatchError(coherence.ErrQueueExpiryUnsupported))
				}
			} else {
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(index).NotTo(gomega.Equal(next))
				count := int32(2)
				if kind == coherence.Dequeue {
					_, err = coherence.Prepend(ctx, q.(coherence.NamedDequeue[string]), "front", expiry)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					head, err := q.PeekHead(ctx)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					g.Expect(head).To(gomega.HaveValue(gomega.Equal("front")))
					count++
				}
				n, err := q.Size(ctx)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(n).To(gomega.Equal(count))
				g.Eventually(func() int32 {
					n, e := q.Size(ctx)
					g.Expect(e).NotTo(gomega.HaveOccurred())
					return n
				}, 15*time.Second, time.Millisecond*100).Should(gomega.Equal(int32(1)))
			}
			v, err := q.PollHead(ctx)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(v).To(gomega.HaveValue(gomega.Equal("permanent")))
			g.Expect(q.IsEmpty(ctx)).To(gomega.BeTrue())
			g.Expect(q.Destroy(ctx)).To(gomega.Succeed())
		})
	}
}
