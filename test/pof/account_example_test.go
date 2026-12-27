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
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// TestJavaAccountExample shares an evolvable Account with the Java member.
// Run through interop.py to supply the independent writer and query.
func TestJavaAccountExample(t *testing.T) {
	if os.Getenv("GO_POF_TEST_PEER") != "1" {
		t.Skip("requires the Java Account peer")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	session := accountSession(t, ctx, os.Getenv("GO_POF_TEST_ADDRESS"), 2)
	for _, store := range []string{"pof", "java"} {
		t.Run(store, func(t *testing.T) {
			name := store + "-accounts-" + uuid.NewString()
			cache, err := coherence.GetNamedCache[string, account](session, name)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := cache.Destroy(ctx); err != nil {
					t.Error(err)
				}
			}()

			java := func(operation string, want int64) {
				t.Helper()
				fmt.Println("PEER account", name, operation)
				var balance int64
				if _, err := fmt.Fscanln(os.Stdin, &balance); err != nil || balance != want {
					t.Fatalf("Java %s got %d, want %d: %v", operation, balance, want, err)
				}
			}
			java("seed", 42)
			predicate := filters.Greater(extractors.Extract[int64]("balance"), 40)
			count := 0
			for row := range cache.EntrySetFilter(ctx, predicate) {
				if row.Err != nil || row.Key != "a" || !validAccount(&row.Value, 42) {
					t.Fatalf("query: %+v", row)
				}
				count++
			}
			if count != 1 {
				t.Fatalf("query returned %d rows", count)
			}

			events := make(chan coherence.MapEvent[string, account], 1)
			listener := coherence.NewMapListener[string, account]().OnUpdated(func(e coherence.MapEvent[string, account]) { events <- e })
			if err = cache.AddKeyListener(ctx, listener, "a"); err != nil {
				t.Fatal(err)
			}
			java("credit", 43)
			var current *account
			select {
			case event := <-events:
				key, keyErr := event.Key()
				old, oldErr := event.OldValue()
				current, err = event.NewValue()
				if keyErr != nil || oldErr != nil || err != nil || key == nil || *key != "a" || !validAccount(old, 42) || !validAccount(current, 43) {
					t.Fatalf("unexpected Account event: %v, %v, %v, %v", event, keyErr, oldErr, err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err = cache.RemoveKeyListener(ctx, listener, "a"); err != nil {
				t.Fatal(err)
			}
			current.Balance++
			if prev, err := cache.Put(ctx, "a", *current); err != nil || !validAccount(prev, 43) {
				t.Fatalf("overwrite: previous=%+v, err=%v", prev, err)
			}
			java("verify", 44)
		})
	}
}

func validAccount(a *account, want int64) bool {
	return a != nil && a.Owner == "Ada" && a.Balance == want && a.Currency != nil && *a.Currency == "EUR"
}
