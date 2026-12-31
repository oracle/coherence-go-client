/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestViewOutcomeFrames(t *testing.T) {
	const wide int64 = 9007199254740993
	for _, format := range []string{"json", "pof"} {
		s := &Session{sessOpts: &SessionOptions{Format: format}}
		frame := func(v any) []byte {
			b, err := sessionSerializer[any](s).Serialize(v)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
		check := func(fields [4][]byte) {
			res, err := decodeOutcome(s, sessionSerializer[int64](s), fields, true)
			if err != nil || !res.Applied || !res.PreviousPresent || res.Previous == nil || *res.Previous != wide {
				t.Fatal(format, res, err)
			}
		}
		check([4][]byte{frame(true), frame(wide), frame(true), frame(nil)})
	}
	for i, values := range []pof.ObjectArray{{true, wide, true, nil}, {true, nil}, {nil, nil, nil, nil, nil}} {
		raw, err := pof.Encode(values)
		if err != nil {
			t.Fatal(err)
		}
		fields, err := pofOutcomeFields(raw)
		if i == 0 {
			if err != nil {
				t.Fatal(err)
			}
			prev, err := NewSerializer[int64]("pof").Deserialize(fields[1])
			if err != nil || prev == nil || *prev != wide {
				t.Fatal(prev, err)
			}
		} else if err == nil {
			t.Fatal("accepted malformed array")
		}
	}
}

func TestViewOutcomeFailure(t *testing.T) {
	for _, body := range []string{`null`, `[true,null]`, `[true,"v",true,null,0]`, `[false,null,null,null]`, `[null,"secret",null,null]`, `[true,null,null,null]`, `[null,null,true,null]`, `[true,"v",true,true]`, `[true,3,true,null]`, `[true,"v",true,null]`} {
		t.Run(body, func(t *testing.T) {
			c, calls := viewBulkFixture(t)
			w := &WritableQueryCache[string, string]{view: c}
			done := make(chan error, 1)
			go func() {
				result, err := w.RemoveReturning(t.Context(), "k")
				if result != (ViewWriteResult[string]{}) {
					t.Error("unconfirmed result", result)
				}
				done <- err
			}()
			call := receiveListener(t, calls)
			if err := call.row([]byte("\x15\"k\""), append([]byte{21}, body...)); err != nil {
				t.Fatal(err)
			}
			if body == `[true,"v",true,null]` {
				call.send(t, "reject")
			} else {
				call.send(t, "ack")
			}
			if err := receiveListener(t, done); err == nil || c.Status().State != ViewRecovering {
				t.Fatal(err, c.Status())
			}
			select {
			case <-calls:
				t.Fatal("unexpected retry")
			default:
			}
		})
	}
}

func TestViewOutcomePreflight(t *testing.T) {
	c, calls := viewBulkFixture(t)
	w := &WritableQueryCache[string, string]{view: c}
	p := &ProposedQueryCache[string, string]{writer: w, accept: func(string) bool { return false }}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := w.PutReturning(ctx, "k", "v"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := p.PutReturning(t.Context(), "k", "bad"); !errors.Is(err, ErrViewProposal) {
		t.Fatal(err)
	}
	for _, ttl := range []time.Duration{time.Second, time.Nanosecond, ExpiryNever} {
		if _, err := w.PutReturningWithExpiry(t.Context(), "k", "v", ttl); !errors.Is(err, ErrGuardedExpiry) {
			t.Fatal(err)
		}
	}
	if c.Status().State != ViewReady {
		t.Fatal(c.Status())
	}
	select {
	case <-calls:
		t.Fatal("dispatched failed preflight")
	default:
	}
}
