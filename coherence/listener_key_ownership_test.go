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

func TestListenerPrivateKey(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](s, "ownership")
			if err != nil {
				t.Fatal(err)
			}
			results := make(chan int, 4)
			l := NewMapListener[int, string]().OnAny(func(e MapEvent[int, string]) {
				k, _ := e.Key()
				v, _ := e.NewValue()
				*k = 99
				*v = "modified"
			}).OnInserted(func(e MapEvent[int, string]) {
				k, _ := e.Key()
				v, _ := e.NewValue()
				if v == nil || *v != "original" || k == nil {
					results <- -1
					return
				}
				results <- *k
			})
			done := runListenerOp(func() error { return m.AddKeyListener(t.Context(), l, 0) })
			receiveListener(t, calls).send(t, "original", "ack", "original")
			requireListenerSuccess(t, done)
			for range 2 {
				if got := receiveListener(t, results); got != 0 {
					t.Fatalf("modified event, key %d", got)
				}
			}
		})
	}
}
func TestListenerPrivateNestedKey(t *testing.T) {
	type record struct{ N *int }
	s, _ := newListenerSession(t, "v1", false)
	m, err := GetNamedMap[record, string](s, "record")
	if err != nil {
		t.Fatal(err)
	}
	e := newMapEventV1(m, &pb.MapEventMessage{Id: 1, Key: append([]byte{jsonSerializationPrefix}, `{"N":7}`...)})
	original, err := e.Key()
	if err != nil {
		t.Fatal(err)
	}
	mutate := NewMapListener[record, string]().OnAny(func(ev MapEvent[record, string]) { k, _ := ev.Key(); *k.N = 99 })
	inspect := NewMapListener[record, string]().OnAny(func(ev MapEvent[record, string]) {
		k, _ := ev.Key()
		if *k.N != 7 || *original.N != 7 || k.N == original.N {
			t.Fatal("shared nested key")
		}
	})
	listenerDelivery[record, string]{listeners: []MapListener[record, string]{mutate, inspect}, events: []mapEvent[record, string]{*e}}.dispatch()
}
