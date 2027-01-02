/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
)

// Test-only identity for distinguishing a peer refusal from a failed transport.
var Rejected = errRejected

func TestContinuousRequest(t *testing.T) {
	for _, tc := range []struct {
		action ContinuousAction
		code   int64
	}{{ContinuousRegister, 1}, {ContinuousRemove, 2}, {ContinuousQuery, 3}} {
		h, s, p := operationPeer(t)
		s.profile.NamedCache = 13
		ctx, err := WithTrace(t.Context(), traceParent, "go=test")
		check(t, err)
		result := make(chan error, 1)
		go func() {
			got, e := h.Continuous(ctx, object(61), object(28), tc.action)
			if e == nil && (tc.code == 3 && !bytes.Equal(got, []byte{21, 0x41, 42}) || tc.code != 3 && got != nil) {
				e = errors.New("wrong continuous result")
			}
			result <- e
		}()
		frame, e := p.readFrame()
		check(t, e)
		// AlwaysFilter, Count, W3C map, then the subclass operation.
		want := message(wireBytes(t, "073e0d004201013d0040021c0040"))
		want = append(want, expectedTrace(t, 3, "go=test")...)
		want.ints(4, pofInt32, tc.code, -1)
		if !bytes.Equal(frame, want) {
			t.Fatalf("action %d: %x != %x", tc.code, frame, want)
		}
		m := request(7, 0, 13, 1)
		m.ints(3)
		if tc.code == 3 {
			m.binary(encoded(t, int32(42)).Bytes())
		} else {
			m.ints(pofNull)
		}
		respond(t, p, append(m, expectedTrace(t, 6, "")...))
		check(t, <-result)
	}
}

func TestContinuousCompletion(t *testing.T) {
	for _, action := range []ContinuousAction{ContinuousRegister, ContinuousRemove, ContinuousQuery} {
		for _, fault := range []string{"loss", "cancel", "wrong-id", "wrong-type", "trailing", "truncated-failure", "missing-value", "rejected"} {
			t.Run(fmt.Sprintf("action-%d/%s", action, fault), func(t *testing.T) {
				h, s, p := operationPeer(t)
				s.profile.NamedCache = 13
				call := func(ctx context.Context) error { _, e := h.Continuous(ctx, object(61), object(28), action); return e }
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				if err := call(ctx); !errors.Is(err, context.Canceled) || errors.Is(err, ErrUncertain) {
					t.Fatalf("before dispatch: %v", err)
				}
				pending, stop := context.WithCancel(t.Context())
				defer stop()
				done := make(chan error, 1)
				go func() { done <- call(pending) }()
				expectRequest(t, p, "073e0d004201013d0040021c00400441")
				switch fault {
				case "loss":
					p.Close()
				case "cancel":
					stop()
				case "wrong-id":
					respond(t, p, wireBytes(t, "07000d0042020364"))
				case "wrong-type":
					respond(t, p, wireBytes(t, "07000d004201034101"))
				case "trailing":
					respond(t, p, wireBytes(t, "07000d004201036440"))
				case "truncated-failure":
					respond(t, p, wireBytes(t, "07000d0042010161"))
				case "missing-value":
					respond(t, p, wireBytes(t, "07000d004201016103"))
				case "rejected":
					respond(t, p, wireBytes(t, "07000d00420101610364"))
				}
				e := <-done
				if errors.Is(e, errRejected) != (fault == "rejected") {
					t.Fatalf("action %d refusal: %v", action, e)
				}
				if e == nil || errors.Is(e, ErrUncertain) != (action != ContinuousQuery && fault != "rejected") || fault == "cancel" && !errors.Is(e, context.Canceled) {
					t.Fatalf("action %d: %v", action, e)
				}
				if !s.IsClosed() {
					t.Fatal("failed connection retained")
				}
			})
		}
	}
}

// The retained handle must recheck the newly negotiated factory even if all
// channel and request numbers are reused. A failed register is never replayed.
func TestContinuousRebind(t *testing.T) {
	a, p := newGeneration(t)
	b, q := newGeneration(t)
	c, r := newGeneration(t)
	a.profile.NamedCache, b.profile.NamedCache, c.profile.NamedCache = 13, 12, 13
	queue := []*Session{a, b, c}
	client, err := newClient(t.Context(), func(context.Context) (*Session, error) {
		if len(queue) == 0 {
			return nil, errors.New("unexpected reconnect")
		}
		s := queue[0]
		queue = queue[1:]
		return s, nil
	})
	check(t, err)
	defer client.Close()
	done := make(chan error, 1)
	var h *Handle
	go func() { var e error; h, e = client.Ensure(t.Context(), "test"); done <- e }()
	ensureReply(t, p)
	check(t, <-done)
	send := func(action ContinuousAction) {
		_, e := h.Continuous(t.Context(), object(61), object(28), action)
		done <- e
	}
	go send(ContinuousRegister)
	expectRequest(t, p, "073e0d004203013d0040021c004004410140")
	p.Close()
	if e := <-done; !errors.Is(e, ErrUncertain) || len(queue) != 2 {
		t.Fatalf("registration loss: %v", e)
	}
	for _, action := range []ContinuousAction{ContinuousRegister, ContinuousRemove, ContinuousQuery} {
		go send(action)
		if e := <-done; !errors.Is(e, ErrContinuousUnsupported) {
			t.Fatalf("legacy: %v", e)
		}
	}
	go func() { _, e := h.Size(t.Context()); done <- e }()
	ensureReply(t, q)
	expectRequest(t, q, "07010c00420340")
	respond(t, q, wireBytes(t, "07000c004203034101"))
	check(t, <-done)
	b.Close()
	go send(ContinuousRemove)
	ensureReply(t, r)
	expectRequest(t, r, "073e0d004203013d0040021c004004410240")
	respond(t, r, wireBytes(t, "07000d0042030364"))
	check(t, <-done)
	h.Deactivate()
	go send(ContinuousQuery)
	if e := <-done; !errors.Is(e, ErrReleased) {
		t.Fatal(e)
	}
}
