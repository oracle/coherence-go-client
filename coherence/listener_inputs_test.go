/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"encoding/json"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	"math"
	"testing"
)

type sliceSelector struct {
	f.Filter
	Parts []string
}

func (s sliceSelector) MarshalJSON() ([]byte, error) { return json.Marshal(s.Filter) }

type badObserver struct {
	MapListener[int, string]
	Tag any
}

func TestListenerIdentities(t *testing.T) {
	for _, proto := range []string{"v0", "v1"} {
		t.Run(proto, func(t *testing.T) {
			s, calls := newListenerSession(t, proto, false)
			m, err := GetNamedMap[int, string](s, "identity")
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			l, _ := recordingListener()
			var nilEvent *f.MapEventFilter
			var nilObserver *badObserver
			sel := sliceSelector{f.Always(), []string{"a"}}
			for _, bad := range []f.Filter{sel, nilEvent} {
				if m.AddFilterListener(ctx, l, bad) == nil || m.RemoveFilterListener(ctx, l, bad) == nil {
					t.Errorf("accepted %T", bad)
				}
			}
			for _, bad := range []MapListener[int, string]{nil, nilObserver, badObserver{l, []string{}}, badObserver{l, math.NaN()}} {
				if m.AddKeyListener(ctx, bad, 1) == nil || m.RemoveKeyListener(ctx, bad, 1) == nil {
					t.Errorf("accepted %T", bad)
				}
			}
			for _, mask := range []f.MapEventMask{0, -1, 64, 65} {
				if m.AddFilterListenerLite(ctx, l, f.NewEventFilterFromMask(mask)) == nil {
					t.Errorf("accepted mask %d", int(mask))
				}
			}
			requireNoPendingListener(t, m)
			for _, good := range []f.Filter{nil, &sel, f.NewEventFilterFromMask(0x3f)} {
				add := runListenerOp(func() error { return m.AddFilterListener(ctx, l, good) })
				receiveListener(t, calls).send(t, "ack")
				requireListenerSuccess(t, add)
				del := runListenerOp(func() error { return m.RemoveFilterListener(ctx, l, good) })
				receiveListener(t, calls).send(t, "ack")
				requireListenerSuccess(t, del)
			}
		})
	}
}
