/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

type finalEventSelector struct {
	*f.MapEventFilter
	data []byte
}

func (e *finalEventSelector) MarshalJSON() ([]byte, error) { return e.data, nil }

func TestLiveFinalEventMasks(t *testing.T) {
	runAggregationCases(t, "final-event-masks", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		for _, typed := range []f.Filter{f.NewEventFilterFromMask(0x3f), f.CacheEvent(7, f.Always(), f.Natural|f.Synthetic)} {
			selected := typed
			if format == "json" {
				data, err := json.Marshal(typed)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				selected = &finalEventSelector{MapEventFilter: f.NewEventFilterFromMask(7), data: data}
			}
			events := make(chan c.MapEvent[string, any], 8)
			listener := c.NewMapListener[string, any]().OnAny(func(event c.MapEvent[string, any]) { events <- event })
			g.Expect(m.AddFilterListener(ctx, listener, selected)).To(gomega.Succeed())
			_, err := m.Put(ctx, "a", int32(7))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			var event c.MapEvent[string, any]
			g.Eventually(events, "10s").Should(gomega.Receive(&event))
			g.Expect(event.Type()).To(gomega.Equal(c.EntryInserted))
			_, err = m.Put(ctx, "a", int32(31))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Eventually(events, "10s").Should(gomega.Receive(&event))
			g.Expect(event.Type()).To(gomega.Equal(c.EntryUpdated))
			_, err = m.Remove(ctx, "a")
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Eventually(events, "10s").Should(gomega.Receive(&event))
			g.Expect(event.Type()).To(gomega.Equal(c.EntryDeleted))
			g.Expect(m.RemoveFilterListener(ctx, listener, selected)).To(gomega.Succeed())
		}
		g.Expect(m.Size(ctx)).To(gomega.Equal(0))
		listener := c.NewMapListener[string, any]()
		g.Expect(m.AddListenerLite(ctx, listener)).To(gomega.Succeed())
		g.Expect(m.RemoveListener(ctx, listener)).To(gomega.Succeed())
	})
}
