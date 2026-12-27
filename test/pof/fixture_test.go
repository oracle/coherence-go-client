/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// Hold a real S3 reference query after the read. Require a subsequent
// Java write to reach the Go listener before releasing the old snapshot.
func TestJavaSnapshotBarrier(t *testing.T) {
	if os.Getenv("GO_POF_TEST_PEER") != "1" {
		t.Skip("run with interop.py and the shared Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	s, err := coherence.NewSession(ctx, coherence.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")),
		coherence.WithPlainText(), coherence.WithFormat("pof"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checkNegotiated(t, s, "pof")
	name := "pof-recovery-" + uuid.NewString()
	peer := func(command, args, want string) {
		t.Helper()
		fmt.Println("PEER", command, name, args)
		var got string
		if _, err := fmt.Fscanln(os.Stdin, &got); err != nil || got != want {
			t.Fatalf("%s %s returned %q, want %q: %v", command, args, got, want, err)
		}
	}
	m, err := coherence.GetNamedCache[string, int32](s, name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.Put(ctx, "a", 11); err != nil {
		t.Fatal(err)
	}
	updates := make(chan coherence.MapEvent[string, int32], 1)
	listener := coherence.NewMapListener[string, int32]().OnUpdated(func(e coherence.MapEvent[string, int32]) {
		updates <- e
	})
	if err = m.AddKeyListener(ctx, listener, "a"); err != nil {
		t.Fatal(err)
	}
	peer("snapshot", "hold", "held")
	peer("recovery", "put a 12", "old=11")
	select {
	case e := <-updates:
		k, ke := e.Key()
		old, oe := e.OldValue()
		next, ne := e.NewValue()
		if ke != nil || oe != nil || ne != nil || k == nil || *k != "a" || old == nil || *old != 11 || next == nil || *next != 12 {
			t.Fatalf("unexpected event: %v, decode errors %v %v %v", e, ke, oe, ne)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	peer("snapshot", "release", "{a=11}")
	peer("recovery", "query 10", "{a=12}")
	if err = m.RemoveKeyListener(ctx, listener, "a"); err != nil {
		t.Fatal(err)
	}
	if err = m.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
}

// Read a Java-written Account through a separate POF session with the
// correct type ID and an incompatible schema. Format negotiation succeeds.
func checkWrongAccountRegistry(t *testing.T, ctx context.Context, name string) {
	t.Helper()
	type wrongAccount struct{ Balance string }
	var registry pof.Registry
	err := pof.Register(&registry, 10002, 2, func(w *pof.Writer, a wrongAccount) {
		w.Write(1, a.Balance)
	}, func(r *pof.Reader) wrongAccount {
		return wrongAccount{Balance: pof.Read[string](r, 1)}
	})
	if err != nil {
		t.Fatal(err)
	}
	s, err := coherence.NewSession(ctx, coherence.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")),
		coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithPOFRegistry(&registry))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	checkNegotiated(t, s, "pof")
	m, err := coherence.GetNamedCache[int32, wrongAccount](s, name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.Get(ctx, 1); err == nil || !strings.Contains(err.Error(), "POF property 1") {
		t.Fatalf("expected wrong-registry error for Java Long as string, got %v", err)
	}
	t.Logf("expected mismatch on v%d with POF negotiated: %v", s.GetProtocolVersion(), err)
}
