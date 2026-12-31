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
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestViewSourceQuery(t *testing.T) {
	for _, end := range []string{"gap", "reject", "cancel", "break", "close"} {
		t.Run(end, func(t *testing.T) {
			c, calls := viewBulkFixture(t)
			s := &ContinuousKeySet[string, string]{view: c}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			seq := s.StreamEntriesFromSource(ctx, filters.Always())
			select {
			case <-calls:
				t.Fatal("eager request")
			default:
			}
			go func() {
				seen := 0
				for row, err := range seq {
					if err != nil {
						if seen != 1 {
							result <- fmt.Errorf("expected one row before error, got %d", seen)
							return
						}
						result <- err
						return
					}
					seen++
					if row.Key != "a" || row.Value != nil || seen > 1 {
						result <- fmt.Errorf("unexpected row %+v", row)
						return
					}
					switch end {
					case "gap":
						c.active.lost(errors.New("gap"))
					case "cancel":
						cancel()
					case "break":
						result <- nil
						return
					case "close":
						c.terminate(ViewClosed, ErrViewClosed)
					}
				}
				result <- errors.New("missing error")
			}()
			call := receiveListener(t, calls)
			if err := call.row([]byte("\x15\"a\""), []byte("\x15null")); err != nil {
				t.Fatal(err)
			}
			if end == "reject" {
				call.send(t, "reject")
			}
			err := <-result
			if end == "reject" {
				if err == nil || !strings.Contains(err.Error(), "rejected") {
					t.Fatalf("missing remote error: %v", err)
				}
				return
			}
			want := map[string]error{"gap": ErrViewUnavailable, "cancel": context.Canceled, "close": ErrViewClosed}[end]
			if !errors.Is(err, want) {
				t.Fatalf("want %v, got %v", want, err)
			}
			call.send(t, "ack")
		})
	}
}

func TestViewSourceQueryValidation(t *testing.T) {
	c, calls := viewBulkFixture(t)
	s := &ContinuousKeySet[string, string]{view: c}
	for _, f := range []filters.Filter{nil, filters.InKeySet(filters.Always(), "x"), filters.NewEventFilterFromFilter(filters.Always())} {
		errorsSeen := 0
		for _, err := range s.StreamKeysFromSource(t.Context(), f) {
			if err == nil {
				t.Fatal("accepted invalid selection")
			}
			errorsSeen++
		}
		if errorsSeen != 1 {
			t.Fatal("missing validation error")
		}
	}
	for _, err := range s.StreamValuesFromSource(t.Context(), filters.Always(), QueryOrder{}) {
		if err == nil {
			t.Fatal("accepted missing comparator")
		}
	}
	select {
	case <-calls:
		t.Fatal("invalid request dispatched")
	default:
	}
}
