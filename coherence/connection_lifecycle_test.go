/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"iter"
	"testing"
)

// Simulate the first view stream seeing EOF before the connectivity
// watcher. A stream-only gap must leave its siblings available.
func TestResetWithdrawsAffectedFronts(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			var fronts []*baseClient[int, string]
			for _, name := range []string{"first", "second"} {
				var m NamedMap[int, string]
				done := runListenerOp(func() error {
					var err error
					m, err = GetNamedMap[int, string](s, name, WithNearCache(&NearCacheOptions{HighUnits: 3, InvalidationStrategy: ListenAllInvalidate}))
					return err
				})
				receiveListener(t, calls).send(t, "ack")
				requireListenerSuccess(t, done)
				bc := m.getBaseClient()
				bc.nearCache.Put(1, "old")
				fronts = append(fronts, bc)
			}
			a, ga := localImage(t)
			b, gb := localImage(t)
			a.bc.session, b.bc.session = s, s
			defer s.trackView(a)()
			defer s.trackView(b)()
			commitValue(t, gb, "3")
			next, stop := iter.Pull2(a.Changes(t.Context(), 4, 64))
			defer stop()
			expect := func(kind ViewChangeKind) {
				t.Helper()
				if event, err, ok := next(); !ok || err != nil || event.Kind != kind {
					t.Fatalf("want %s, got %+v %v", kind, event, err)
				}
			}
			expect(ViewSynchronized)
			ga.lost(errors.New("one stream failed"))
			expect(ViewReset)
			if b.Status().Entries != 1 || fronts[0].nearCache.Size() != 1 {
				t.Fatal("independent stream withdrawn")
			}
			fresh := a.startGeneration()
			if err := fresh.reconcile(t.Context(), viewImage{rows: make(map[string]string)}, true); err != nil {
				t.Fatal(err)
			}
			expect(ViewSynchronized)
			if err := s.conn.Close(); err != nil {
				t.Fatal(err)
			}
			fresh.lost(ErrListenerUnavailable)
			expect(ViewReset)
			if st := b.Status(); st.State != ViewRecovering || st.Entries != 0 {
				t.Fatalf("sibling still visible: %+v", st)
			}
			for _, bc := range fronts {
				if bc.nearGeneration() != nil || bc.nearCache.Size() != 0 {
					t.Fatalf("stale front %s", bc.name)
				}
			}
		})
	}
}

func TestExtendTransitionDelivery(t *testing.T) {
	s := &Session{}
	entered := make(chan SessionLifecycleEventType, 3)
	resume := make(chan struct{})
	s.AddSessionLifecycleListener(NewSessionLifecycleListener().OnAny(func(e SessionLifecycleEvent) {
		entered <- e.Type()
		<-resume
	}))
	s.extendTransition(false)
	if receiveListener(t, entered) != Disconnected {
		t.Fatal("missing disconnect")
	}
	s.extendTransition(true)
	s.extendTransition(false)
	close(resume)
	if receiveListener(t, entered) != Reconnected || receiveListener(t, entered) != Disconnected {
		t.Fatal("transition order")
	}
}

func TestAbandonBeforeWriterClaim(t *testing.T) {
	d := &mutationDispatch{}
	if err := d.finish(context.Canceled); errors.Is(err, ErrUncertainMutation) || d.begin() {
		t.Fatal("late writer took the request")
	}
}
