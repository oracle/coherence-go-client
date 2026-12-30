/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"slices"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestScopedPutAdmissionAndFailure(t *testing.T) {
	c, calls := viewBulkFixture(t)
	w := &WritableQueryCache[string, string]{view: c, existingOnly: true}
	if out, err := w.PutAll(t.Context(), nil); err != nil || len(out) != 0 {
		t.Fatal(out, err)
	}
	if _, err := w.PutAll(t.Context(), []Entry[string, string]{{Key: "a"}, {Key: "a"}}); !errors.Is(err, ErrInvalidJSONKey) {
		t.Fatal(err)
	}
	var decisions []bool
	done := make(chan error, 1)
	go func() {
		var err error
		decisions, err = w.PutAll(t.Context(), []Entry[string, string]{{Key: "a", Value: "one"}, {Key: "b", Value: "two"}, {Key: "c", Value: "three"}})
		done <- err
	}()
	first := receiveListener(t, calls)
	if err := first.row([]byte("\x15\"a\""), []byte("\x15[true,null]")); err != nil {
		t.Fatal(err)
	}
	first.send(t, "ack")
	second := receiveListener(t, calls)
	second.send(t, "reject")
	if err := receiveListener(t, done); err == nil || !slices.Equal(decisions, []bool{true}) || c.Status().State != ViewRecovering {
		t.Fatal(err, decisions, c.Status())
	}
	select {
	case <-calls:
		t.Fatal("unexpected continuation or replay")
	default:
	}
}

func TestFilteredMutationPartial(t *testing.T) {
	c, calls := viewBulkFixture(t)
	w := &WritableQueryCache[string, string]{view: c}
	if _, err := InvokeViewFilter[string, string, bool](t.Context(), w, nil, processors.Nop()); err == nil {
		t.Fatal("accepted missing filter")
	}
	var rows []Entry[string, *bool]
	done := make(chan error, 1)
	go func() {
		var err error
		rows, err = InvokeViewFilter[string, string, bool](t.Context(), w, filters.Always(), processors.Nop())
		done <- err
	}()
	call := receiveListener(t, calls)
	if err := call.row([]byte("\x15\"a\""), []byte("\x15true")); err != nil {
		t.Fatal(err)
	}
	call.send(t, "reject")
	if err := receiveListener(t, done); err == nil || len(rows) != 1 || rows[0].Key != "a" || !*rows[0].Value || c.Status().State != ViewRecovering {
		t.Fatal(err, rows, c.Status())
	}
	select {
	case <-calls:
		t.Fatal("replayed filtered processor")
	default:
	}
}
