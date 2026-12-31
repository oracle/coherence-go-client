/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"strconv"
	"testing"
)

func TestReconcileRows(t *testing.T) {
	s, calls := scriptedSession(t, "v1", false, nil)
	m, err := GetNamedMap[string, int32](s, "repairs")
	if err != nil {
		t.Fatal(err)
	}
	var rows []Entry[string, *int32]
	read := func(ctx context.Context, keys ...string) <-chan error {
		return runListenerOp(func() error {
			var failure error
			rows, failure = ReconcileRows(ctx, m, nil, keys)
			return failure
		})
	}
	done := read(t.Context(), "null", "skip", "zero", "null")
	call := receiveListener(t, calls)
	if err = call.row([]byte("\x15\"zero\""), []byte("\x150")); err != nil {
		t.Fatal(err)
	}
	if err = call.row([]byte("\x15\"null\""), []byte("\x15null")); err != nil {
		t.Fatal(err)
	}
	call.send(t, "ack")
	if err = receiveListener(t, done); err != nil || len(rows) != 2 || rows[0].Key != "null" || rows[0].Value != nil || rows[1].Key != "zero" || rows[1].Value == nil || *rows[1].Value != 0 {
		t.Fatalf("nullable rows %v: %v", rows, err)
	}
	keys := make([]string, 257)
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	for _, abort := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		done = read(ctx, keys...)
		first := receiveListener(t, calls)
		if err = first.row([]byte("\x15\"0\""), []byte("\x157")); err != nil {
			cancel()
			t.Fatal(err)
		}
		first.send(t, "ack")
		last := receiveListener(t, calls)
		if abort {
			cancel()
		} else {
			last.send(t, "reject")
		}
		err = receiveListener(t, done)
		cancel()
		if err == nil || rows != nil || abort && !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel=%v leaked rows %v: %v", abort, rows, err)
		}
	}
	empty, err := ReconcileEntries(t.Context(), m, nil, nil)
	if empty == nil || len(empty) != 0 || err != nil {
		t.Fatalf("empty map %v: %v", empty, err)
	}
}
