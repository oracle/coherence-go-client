/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"fmt"
	"testing"
	"time"

	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

type encodedEventMask struct {
	*f.MapEventFilter
	wire  string
	calls int
}

func (e *encodedEventMask) MarshalJSON() ([]byte, error) { e.calls++; return []byte(e.wire), nil }
func eventMaskSelector(wire string) *encodedEventMask {
	return &encodedEventMask{MapEventFilter: f.NewEventFilterFromMask(7), wire: wire}
}

func TestListenerFinalEventMasks(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](s, "event-masks")
			if err != nil {
				t.Fatal(err)
			}
			listener, _ := recordingListener()
			for _, name := range []string{"filter.MapEventFilter", "util.filter.MapEventFilter", "filter.CacheEventFilter", "util.filter.CacheEventFilter"} {
				for _, mask := range []string{"0", "-1", "64", "1.5", `"1"`, "true", "null"} {
					selector := eventMaskSelector(fmt.Sprintf(`{"@class":%q,"mask":%s,"syntheticMask":3}`, name, mask))
					ctx, cancel := context.WithTimeout(t.Context(), time.Second)
					err = m.AddFilterListenerLite(ctx, listener, selector)
					cancel()
					if err == nil || selector.calls != 1 {
						t.Fatalf("%s %s: calls=%d err=%v", name, mask, selector.calls, err)
					}
				}
			}
			for _, wire := range []string{
				`{"@class":"filter.MapEventFilter"}`,
				`{"@class":"filter.CacheEventFilter","mask":7}`,
				`{"@class":"filter.CacheEventFilter","mask":7,"syntheticMask":4}`,
				`{"@class":"filter.MapEventTransformerFilter","filter":{"@class":"filter.MapEventFilter","mask":0},"transformer":{"@class":"transformer.SemiLiteEventTransformer"}}`,
			} {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				err = m.AddFilterListener(ctx, listener, eventMaskSelector(wire))
				cancel()
				if err == nil {
					t.Fatal("accepted invalid final event control")
				}
			}
			requireNoPendingListener(t, m)
			select {
			case <-calls:
				t.Fatal("invalid event control dispatched")
			default:
			}
			for _, wire := range []string{
				`{"@class":"filter.MapEventFilter","mask":63}`,
				`{"@class":"util.filter.CacheEventFilter","mask":7,"syntheticMask":3}`,
			} {
				selector := eventMaskSelector(wire)
				done := runListenerOp(func() error { return m.AddFilterListener(t.Context(), listener, selector) })
				receiveListener(t, calls).send(t, "ack")
				requireListenerSuccess(t, done)
				done = runListenerOp(func() error { return m.RemoveFilterListener(t.Context(), listener, selector) })
				receiveListener(t, calls).send(t, "ack")
				requireListenerSuccess(t, done)
				if selector.calls != 1 {
					t.Fatalf("control encoded %d times", selector.calls)
				}
			}
			requireNoPendingListener(t, m)
		})
	}
}
