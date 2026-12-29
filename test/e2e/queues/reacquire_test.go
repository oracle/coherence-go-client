/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package queues

import (
	"context"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/test/utils"
)

func TestReacquireAfterPeerDestroy(t *testing.T) {
	for _, kind := range []coherence.NamedQueueType{coherence.Queue, coherence.PagedQueue, coherence.Dequeue} {
		t.Run(kind.String(), func(t *testing.T) {
			g := gomega.NewWithT(t)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			observer, err := utils.GetSession()
			g.Expect(err).NotTo(gomega.HaveOccurred())
			defer observer.Close()
			peer, err := utils.GetSession()
			g.Expect(err).NotTo(gomega.HaveOccurred())
			defer peer.Close()
			name := "reacquire-" + kind.String()
			old := getQueue[string](g, observer, name, kind)
			sibling := getQueue[bool](g, observer, name+"-sibling", coherence.Queue)
			g.Expect(sibling.OfferTail(ctx, false)).To(gomega.Succeed())
			g.Expect(old.OfferTail(ctx, "old")).To(gomega.Succeed())
			events := make(chan struct{}, 2)
			listener := coherence.NewQueueLifecycleListener[string]().OnDestroyed(func(_ coherence.QueueLifecycleEvent[string]) { events <- struct{}{} })
			g.Expect(old.AddLifecycleListener(listener)).To(gomega.Succeed())
			g.Expect(getQueue[string](g, peer, name, kind).Destroy(ctx)).To(gomega.Succeed())
			select {
			case <-events:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			_, err = old.Size(ctx)
			g.Expect(err).To(gomega.Equal(coherence.ErrQueueDestroyedOrReleased))
			writer := getQueue[string](g, peer, name, kind)
			g.Expect(writer.OfferTail(ctx, "fresh")).To(gomega.Succeed())
			current := getQueue[string](g, observer, name, kind)
			old.Release()
			g.Expect(getQueue[bool](g, observer, name+"-sibling", coherence.Queue)).To(gomega.BeIdenticalTo(sibling))
			flag, err := sibling.PollHead(ctx)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(flag).To(gomega.HaveValue(gomega.BeFalse()))
			marker, err := current.PollHead(ctx)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(marker).To(gomega.HaveValue(gomega.Equal("fresh")))
			if kind == coherence.Dequeue {
				g.Expect(current.(coherence.NamedDequeue[string]).OfferHead(ctx, "")).To(gomega.Succeed())
				marker, err = writer.(coherence.NamedDequeue[string]).PollTail(ctx)
			} else {
				g.Expect(current.OfferTail(ctx, "")).To(gomega.Succeed())
				marker, err = writer.PollHead(ctx)
			}
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(marker).To(gomega.HaveValue(gomega.Equal("")))
			g.Expect(current.Destroy(ctx)).To(gomega.Succeed())
			g.Expect(sibling.Destroy(ctx)).To(gomega.Succeed())
			g.Expect(events).To(gomega.BeEmpty())
		})
	}
}

// Releasing a handle keeps the proxy's existing kind. A rejected ensure
// must not occupy the name or remove the queue's retained contents.
func TestQueueRetryAfterWrongKind(t *testing.T) {
	g := gomega.NewWithT(t)
	session, err := utils.GetSession()
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer session.Close()
	ctx := t.Context()
	name := "reacquire-after-wrong-kind"
	queue := getQueue[int](g, session, name, coherence.Queue)
	g.Expect(queue.OfferTail(ctx, 0)).To(gomega.Succeed())
	queue.Release()
	_, err = coherence.GetNamedDeQueue[int](ctx, session, name)
	g.Expect(err).To(gomega.HaveOccurred())
	queue = getQueue[int](g, session, name, coherence.Queue)
	value, err := queue.PollHead(ctx)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(value).To(gomega.HaveValue(gomega.Equal(0)))
	g.Expect(queue.Destroy(ctx)).To(gomega.Succeed())
}
