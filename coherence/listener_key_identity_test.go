/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"testing"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
)

func TestListenerJSONIdentity(t *testing.T) {
	type key struct {
		ID   *int64
		Name string
	}
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[key, string](s, "identity")
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			const n int64 = 9007199254740993
			received := make(chan int64, 4)
			l := NewMapListener[key, string]().OnAny(func(e MapEvent[key, string]) {
				k, decodeErr := e.Key()
				if decodeErr != nil || k == nil || k.ID == nil {
					received <- 0
					return
				}
				received <- *k.ID
			})
			x, y := n, n
			add := func() error { return m.AddKeyListener(ctx, l, key{&x, "a"}) }
			done := runListenerOp(add)
			receiveListener(t, calls).send(t, "reject")
			if receiveListener(t, done) == nil || len(GetKeyListenerGroupMap(m)) != 0 {
				t.Fatal("failed subscription retained")
			}
			done = runListenerOp(add)
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
			x--
			equivalent := key{&y, "a"}
			if err = m.AddKeyListener(ctx, l, equivalent); err != nil {
				t.Fatal(err)
			}
			bc := m.getBaseClient()
			loseListeners(t, bc.listeners.set.recovery)
			receiveListener(t, calls).send(t, "ack")
			settled(t, bc.listeners.set.recovery)
			for _, raw := range []string{`{"ID":9007199254740992,"Name":"a"}`, `{"ID":9007199254740993,"Name":"\u0061"}`} {
				evt := newMapEventV1(m, &pb.MapEventMessage{Id: 1, Key: append([]byte{jsonSerializationPrefix}, raw...)})
				bc.dispatchMapEvent(evt, nil)
			}
			if got := receiveListener(t, received); got != n {
				t.Fatalf("received key %d", got)
			}
			done = runListenerOp(func() error { return m.RemoveKeyListener(ctx, l, equivalent) })
			if call := receiveListener(t, calls); call.subscribe {
				t.Fatal("expected unsubscribe")
			} else {
				call.send(t, "ack")
			}
			requireListenerSuccess(t, done)
			if len(GetKeyListenerGroupMap(m)) != 0 || len(bc.listeners.byJSON) != 0 {
				t.Fatal("removed route retained")
			}
		})
	}
}
