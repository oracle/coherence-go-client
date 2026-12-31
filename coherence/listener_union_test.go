/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestListenerNotificationUnion(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			ctx := t.Context()
			session, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](session, "union")
			if err != nil {
				t.Fatal(err)
			}
			l, events := recordingListener()
			a, b := filters.Always(), filters.Always()
			done := runListenerOp(func() error { return m.AddKeyListener(ctx, l, 0) })
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
			done = runListenerOp(func() error { return m.AddFilterListener(ctx, l, a) })
			route := receiveListener(t, calls)
			route.send(t, "pending", "ack")
			requireListenerSuccess(t, done)
			if err = m.AddFilterListener(ctx, l, b); err != nil {
				t.Fatal(err)
			}
			route.send(t, "same", "same")
			done = runListenerOp(func() error { return m.RemoveKeyListener(ctx, l, 0) })
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
			bc := m.getBaseClient()
			event := newMapEventV1(m, scriptEvent(route.filterID, "duplicate-id"))
			bc.dispatchMapEvent(event, []int64{route.filterID, route.filterID})
			if err = m.RemoveFilterListener(ctx, l, a); err != nil {
				t.Fatal(err)
			}
			route.send(t, "remaining")
			for _, want := range []string{"pending", "same", "same", "duplicate-id", "remaining"} {
				if got := receiveListener(t, events); got != want {
					t.Fatalf("got %q, want %q", got, want)
				}
			}
		})
	}
}
