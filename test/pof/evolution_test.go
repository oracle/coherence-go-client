/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

type account struct {
	Owner    string
	Balance  int64
	Currency *string
	State    pof.Evolution
}

// Both sessions map the same Go type and Java ID, but only v2 knows currency.
func accountSession(t *testing.T, ctx context.Context, address string, version int32) *coherence.Session {
	t.Helper()
	var registry pof.Registry
	write := func(w *pof.Writer, a account) {
		w.Write(0, a.Owner)
		w.Write(1, a.Balance)
		if version == 2 {
			w.Write(2, a.Currency)
		}
	}
	read := func(r *pof.Reader) account {
		a := account{Owner: pof.Read[string](r, 0), Balance: pof.Read[int64](r, 1)}
		if version == 2 {
			if currency, ok := pof.ReadOptional[string](r, 2); ok {
				a.Currency = &currency
			}
		}
		return a
	}
	lastIndex := int32(1)
	if version == 2 {
		lastIndex = 2
	}
	if err := pof.RegisterEvolvable(&registry, 10002, version, lastIndex, write, read, func(a *account) *pof.Evolution {
		return &a.State
	}); err != nil {
		t.Fatal(err)
	}
	s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(),
		coherence.WithFormat("pof"), coherence.WithPOFRegistry(&registry))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if s.GetProtocolVersion() != 1 || s.GetOptions().Format != "pof" {
		t.Fatalf("unexpected negotiation v%d, %q", s.GetProtocolVersion(), s.GetOptions().Format)
	}
	return s
}

func TestLivePOFEvolution(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("set GO_POF_TEST_ADDRESS to the dedicated Java fixture address")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)
	v1 := accountSession(t, ctx, address, 1)
	v2 := accountSession(t, ctx, address, 2)
	for _, storage := range []string{"pof", "java"} {
		t.Run(storage, func(t *testing.T) {
			t.Parallel()
			name := storage + "-go-evolution-" + uuid.NewString()
			old, err := coherence.GetNamedCache[string, account](v1, name)
			if err != nil {
				t.Fatal(err)
			}
			current, err := coherence.GetNamedCache[string, account](v2, name)
			if err != nil {
				t.Fatal(err)
			}
			currency := "EUR"
			if prev, err := current.Put(ctx, "a", account{Owner: "Ada", Balance: 42, Currency: &currency}); err != nil || prev != nil {
				t.Fatalf("v2 insert: %+v, %v", prev, err)
			}
			legacy, err := old.Get(ctx, "a")
			if err != nil || legacy == nil || legacy.Owner != "Ada" || legacy.Balance != 42 || legacy.Currency != nil || legacy.State.DataVersion() != 2 {
				t.Fatalf("v1 read: %+v, %v", legacy, err)
			}
			legacy.Balance++
			if prev, err := old.Put(ctx, "a", *legacy); err != nil || prev == nil || prev.Balance != 42 || prev.State != legacy.State {
				t.Fatalf("v1 overwrite: %+v, %v", prev, err)
			}
			got, err := current.Get(ctx, "a")
			if err != nil || got == nil || got.Owner != "Ada" || got.Balance != 43 || got.Currency == nil || *got.Currency != currency || got.State.DataVersion() != 2 {
				t.Fatalf("v2 after v1 edit: %+v, %v", got, err)
			}
			if _, err = old.Put(ctx, "b", account{Owner: "Ada", Balance: 1}); err != nil {
				t.Fatal(err)
			}
			got, err = current.Get(ctx, "b")
			if err != nil || got == nil || got.Owner != "Ada" || got.Balance != 1 || got.Currency != nil {
				t.Fatalf("v2 defaults: %+v, %v", got, err)
			}
			if err = current.Destroy(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
