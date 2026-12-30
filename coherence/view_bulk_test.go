/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"strings"
	"testing"
)

func viewBulkFixture(t *testing.T) (*ContinuousQueryCache[string, string], <-chan listenerCall) {
	t.Helper()
	s, calls := newListenerSession(t, "v1", false)
	source, err := GetNamedMap[string, string](s, "source-bulk")
	if err != nil {
		t.Fatal(err)
	}
	predicate, err := s.freezePredicate(filters.Always())
	if err != nil {
		t.Fatal(err)
	}
	life, stop := context.WithCancelCause(t.Context())
	t.Cleanup(func() { stop(nil) })
	c := &ContinuousQueryCache[string, string]{source: source, bc: source.getBaseClient(), life: life, stop: stop, predicate: predicate, changed: make(chan struct{})}
	c.startGeneration()
	c.status.State = ViewReady
	return c, calls
}
func TestViewBulkReadBarrier(t *testing.T) {
	for _, mode := range []string{"reject", "gap", "ack"} {
		t.Run(mode, func(t *testing.T) {
			c, calls := viewBulkFixture(t)
			view := &ContinuousKeySet[string, string]{view: c}
			keys := make([]string, 257)
			for i := range keys {
				keys[i] = fmt.Sprint(i)
			}
			var rows []Entry[string, *string]
			done := make(chan error, 1)
			go func() {
				var err error
				rows, err = view.GetAllFromSource(t.Context(), keys)
				done <- err
			}()
			first := receiveListener(t, calls)
			if first.request != pb1.NamedCacheRequestType_QueryEntries {
				t.Fatal(first.request)
			}
			if err := first.row([]byte("\x15\"0\""), []byte("\x15\"first\"")); err != nil {
				t.Fatal(err)
			}
			first.send(t, "ack")
			last := receiveListener(t, calls)
			if mode == "gap" {
				c.active.lost(errors.New("gap"))
			} else {
				if err := last.row([]byte("\x15\"256\""), []byte("\x15null")); err != nil {
					t.Fatal(err)
				}
				last.send(t, mode)
			}
			err := receiveListener(t, done)
			if mode == "ack" {
				if err != nil || len(rows) != 2 || rows[0].Key != "0" || rows[0].Value == nil || *rows[0].Value != "first" || rows[1].Key != "256" || rows[1].Value != nil {
					t.Fatalf("rows %v: %v", rows, err)
				}
			} else if err == nil || rows != nil || (mode == "gap" && !errors.Is(err, ErrViewUnavailable)) {
				t.Fatalf("published incomplete result %v: %v", rows, err)
			}
		})
	}
}

func TestViewBulkPartialInvocation(t *testing.T) {
	c, calls := viewBulkFixture(t)
	w := &WritableQueryCache[string, string]{view: c}
	var rows []Entry[string, *bool]
	done := make(chan error, 1)
	go func() {
		var err error
		rows, err = InvokeViewKeys[string, string, bool](t.Context(), w, []string{"a", "b"}, processors.Nop())
		done <- err
	}()
	call := receiveListener(t, calls)
	if call.request != pb1.NamedCacheRequestType_Invoke {
		t.Fatal(call.request)
	}
	if err := call.row([]byte("\x15\"a\""), []byte("\x15true")); err != nil {
		t.Fatal(err)
	}
	call.send(t, "reject")
	err := receiveListener(t, done)
	if err == nil || !strings.Contains(err.Error(), "rejected") || len(rows) != 1 || rows[0].Key != "a" || rows[0].Value == nil || !*rows[0].Value {
		t.Fatalf("%v: %v", rows, err)
	}
	if c.Status().State != ViewRecovering {
		t.Fatal(c.Status())
	}
	select {
	case <-calls:
		t.Fatal("replayed processor")
	default:
	}
}

func TestViewBulkAdmission(t *testing.T) {
	c, calls := viewBulkFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := AggregateViewKeys(ctx, c, []string{"a"}, aggregators.Count()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := AggregateViewFilter(t.Context(), c, filters.InKeySet(filters.Always(), "a"), aggregators.Count()); err == nil {
		t.Fatal("nested key set accepted")
	}
	if _, err := InvokeViewKeys[string, string, bool](t.Context(), &WritableQueryCache[string, string]{view: c}, []string{"a", "a"}, processors.Nop()); err == nil {
		t.Fatal("repeated target accepted")
	}
	select {
	case <-calls:
		t.Fatal("unexpected dispatch")
	default:
	}
}
