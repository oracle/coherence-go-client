/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"

	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func answerPrime(t *testing.T, calls <-chan listenerCall) {
	t.Helper()
	next := receiveListener(t, calls)
	if !next.priming || !next.subscribe || next.lite || next.filterID != 0 {
		t.Fatalf("not a private key prime: %+v", next)
	}
	next.send(t, "prime", "ack")
}

func TestActiveListenerFlags(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		for _, first := range []bool{false, true} {
			label := "ordinary-first"
			if first {
				label = "priming-first"
			}
			t.Run(protocol+"/"+label, func(t *testing.T) {
				s, calls := newListenerSession(t, protocol, false)
				m, err := GetNamedMap[int, string](s, "flags")
				if err != nil {
					t.Fatal(err)
				}
				var second NamedMap[int, string] = m
				if protocol == "v1" {
					second, err = GetNamedCache[int, string](s, m.Name())
					if err != nil {
						t.Fatal(err)
					}
				}
				ctx := t.Context()
				a, b := NewMapListener[int, string](), NewMapListener[int, string]()
				special := b
				if first {
					special = a
				}
				special.SetSynchronous()
				special.SetPriming()
				done := runListenerOp(func() error { return m.AddKeyListener(ctx, a, 0) })
				initial := receiveListener(t, calls)
				if initial.priming {
					t.Fatal("wrong installed priming flag")
				}
				initial.send(t, "ack")
				if first {
					answerPrime(t, calls)
				}
				requireListenerSuccess(t, done)
				done = runListenerOp(func() error { return second.AddKeyListener(ctx, b, 0) })
				if !first {
					next := receiveListener(t, calls)
					if protocol == "v1" && !next.priming {
						if !next.synchronous {
							t.Fatal("missing synchronous upgrade")
						}
						next.send(t, "ack")
						next = receiveListener(t, calls)
					}
					if !next.priming || !next.subscribe {
						t.Fatal("no fresh prime")
					}
					next.send(t, "ack", "prime")
				}
				requireListenerSuccess(t, done)
				if err = m.RemoveKeyListener(ctx, a, 0); err != nil {
					t.Fatal(err)
				}
				r := m.getBaseClient().listeners.set.recovery
				loseListeners(t, r)
				replay := receiveListener(t, calls)
				if !replay.subscribe || replay.priming || replay.synchronous != (!first && protocol == "v1") {
					t.Fatal("recovered flags do not reflect surviving owner")
				}
				replay.send(t, "ack")
				if !first {
					answerPrime(t, calls)
				}
				settled(t, r)
				done = runListenerOp(func() error { return second.RemoveKeyListener(ctx, b, 0) })
				last := receiveListener(t, calls)
				if last.subscribe || last.priming != replay.priming || last.synchronous != replay.synchronous {
					t.Fatal("teardown differs from replay")
				}
				last.send(t, "ack")
				requireListenerSuccess(t, done)
			})
		}
	}
}

func TestPrimingSelection(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](s, "priming")
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			listener, events := recordingListener()
			listener.SetPriming()
			for _, bad := range []f.Filter{f.Always(), f.InKeySet(f.Never(), 0), f.InKeySet(nil, 1, 1), f.InKeySet(nil, "x")} {
				if err = m.AddFilterListener(ctx, listener, bad); err == nil {
					t.Fatalf("accepted %T", bad)
				}
			}
			if err = m.AddFilterListener(ctx, listener, f.InKeySet[int](nil)); err != nil {
				t.Fatal(err)
			}
			selection := f.InKeySet(nil, 0, 1)
			done := runListenerOp(func() error { return m.AddFilterListener(ctx, listener, selection) })
			a := receiveListener(t, calls)
			if a.priming || a.filterID != 0 {
				t.Fatal("expected a key subscription")
			}
			a.send(t, "ack")
			answerPrime(t, calls)
			if got := receiveListener(t, events); got != "prime" {
				t.Fatal(got)
			}
			receiveListener(t, calls).send(t, "reject")
			if receiveListener(t, done) == nil || len(GetKeyListenerGroupMap(m)) != 1 {
				t.Fatal("rejected key retained or acknowledged key lost")
			}
			// A repeated registration must stage the fresh value until its ACK.
			done = runListenerOp(func() error { return m.AddKeyListener(ctx, listener, 0) })
			repeat := receiveListener(t, calls)
			bc := m.getBaseClient()
			repeat.send(t, "prime", "reject")
			if receiveListener(t, done) == nil {
				t.Fatal("expected rejection")
			}
			done = runListenerOp(func() error { return m.AddKeyListener(ctx, listener, 0) })
			repeat = receiveListener(t, calls)
			repeat.send(t, "ack", "prime")
			requireListenerSuccess(t, done)
			if got := receiveListener(t, events); got != "prime" {
				t.Fatal(got)
			}
			if err = m.RemoveFilterListener(ctx, listener, selection); err != nil {
				t.Fatal(err)
			}
			a.send(t, "direct")
			if got := receiveListener(t, events); got != "direct" {
				t.Fatal(got)
			}
			done = runListenerOp(func() error { return m.AddKeyListener(ctx, listener, 0) })
			receiveListener(t, calls).send(t, "wrong-prime", "ack")
			if receiveListener(t, done) == nil {
				t.Fatal("accepted a prime for a different key")
			}
			// A late ACK for a canceled repeat cannot install a new owner.
			pending, cancel := context.WithCancel(ctx)
			other := NewMapListener[int, string]()
			other.SetPriming()
			done = runListenerOp(func() error { return m.AddKeyListener(pending, other, 0) })
			late := receiveListener(t, calls)
			cancel()
			if !errors.Is(receiveListener(t, done), context.Canceled) {
				t.Fatal("repeat not canceled")
			}
			_ = late.reply("ack")
			a.send(t, "survivor")
			if got := receiveListener(t, events); got != "survivor" {
				t.Fatal(got)
			}
			loseListeners(t, bc.listeners.set.recovery)
			replay := receiveListener(t, calls)
			if replay.priming || !replay.subscribe {
				t.Fatal("lost original subscription")
			}
			replay.send(t, "ack")
			answerPrime(t, calls)
			settled(t, bc.listeners.set.recovery)
			if len(GetKeyListenerGroupListeners(m, 0)) != 1 {
				t.Fatal("late subscriber retained")
			}
		})
	}
}

func TestPrimingTeardown(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](s, "teardown")
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			first, second := NewMapListener[int, string](), NewMapListener[int, string]()
			first.SetPriming()
			first.SetSynchronous()
			done := runListenerOp(func() error { return m.AddKeyListener(ctx, first, 0) })
			initial := receiveListener(t, calls)
			initial.send(t, "ack")
			answerPrime(t, calls)
			requireListenerSuccess(t, done)
			if err = m.AddKeyListenerLite(ctx, second, 0); err != nil {
				t.Fatal(err)
			}
			if err = m.RemoveKeyListener(ctx, first, 0); err != nil {
				t.Fatal(err)
			}
			done = runListenerOp(func() error { return m.RemoveKeyListener(ctx, second, 0) })
			last := receiveListener(t, calls)
			if last.subscribe || last.priming || last.synchronous != initial.synchronous || last.lite {
				t.Fatal("teardown did not match installed subscription")
			}
			last.send(t, "ack")
			requireListenerSuccess(t, done)
		})
	}
}
