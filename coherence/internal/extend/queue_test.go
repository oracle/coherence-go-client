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
	"math"
	"testing"
	"time"
)

// Vectors from stock Java CE 26.10 QueueKey.head/tail, boxed association
// partitions, QueueOfferResult and QueuePollResult using ConfigurablePofContext.
func TestQueueRoutingKeys(t *testing.T) {
	for _, tt := range []struct {
		hash      int32
		id        int64
		decorated string
	}{
		{1767557243, math.MaxInt64, "0ddbe7ed5c15880d000041bba1d6950d0142bfffffffffffffffff0140"},
		{1767557243, math.MinInt64, "0ddbe7ed5c15880d000041bba1d6950d0142ffffffffffffffffff0140"},
	} {
		k, err := queueRoutingKey(tt.hash, tt.id)
		check(t, err)
		if !bytes.Equal(k, wireBytes(t, tt.decorated)) {
			t.Fatalf("association decoration %x", k)
		}
	}
}

func TestQueueResults(t *testing.T) {
	for _, tt := range []struct {
		frame    string
		id       int64
		accepted bool
	}{
		{"15890d01004200016a40", 0, true},
		{"15890d01004240016a40", -1, true},
		{"15890d01004201016b40", 1, false},
		{"15890d01004201016c40", 1, false},
	} {
		b := wireBytes(t, tt.frame)
		id, ok, err := decodeQueueOffer(b)
		check(t, err)
		if ok != tt.accepted || id != tt.id {
			t.Fatalf("offer %s returned %d %v", tt.frame, id, ok)
		}
		for i := range b {
			if _, _, err = decodeQueueOffer(b[:i]); err == nil {
				t.Fatalf("truncated offer %x", b[:i])
			}
		}
	}
	for _, frame := range []string{"15890d01004200016940", "15890d01004200016d40", "15890d010042ffffffffffffffffff01016a40", "15890d01004200016a4040", "15890d02004200016a40"} {
		if _, _, err := decodeQueueOffer(wireBytes(t, frame)); err == nil {
			t.Fatalf("accepted malformed offer %s", frame)
		}
	}
	const empty = "158a0d010042ffffffffffffffffff0140"
	v, err := decodeQueuePoll(wireBytes(t, empty))
	check(t, err)
	if v != nil {
		t.Fatalf("expected empty poll: %x", v)
	}
	for _, frame := range []string{"158a0d01004200014c0a1542818080808080802040", "158a0d01004240014c0a1542818080808080802040"} {
		b := wireBytes(t, frame)
		v, err = decodeQueuePoll(b)
		check(t, err)
		if !bytes.Equal(v, wireBytes(t, "15428180808080808020")) {
			t.Fatalf("poll %x", v)
		}
		for i := range b {
			if _, err = decodeQueuePoll(b[:i]); err == nil {
				t.Fatalf("truncated poll %x", b[:i])
			}
		}
	}
	for _, frame := range []string{empty + "40", "158a0d0100420040", "158a0d01004200014c02156440", "158a0d01004200014c011540", "158a0d010042ffffffffffffffffff01014c0315410040"} {
		if _, err = decodeQueuePoll(wireBytes(t, frame)); err == nil {
			t.Fatalf("accepted malformed poll %s", frame)
		}
	}
}

func TestQueueDestroyNeedsServiceReply(t *testing.T) {
	for _, mode := range []string{"confirmed", "wrong-id", "disconnect", "false"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			events := make(chan Event, 1)
			w, p := openTestWatch(t, events)
			q := &Queue{w: w}
			done := make(chan error, 1)
			go func() { done <- q.Destroy(ctx) }()
			expectRequest(t, p, "020201004203")
			respond(t, p, wireBytes(t, "0014040041070164"))
			select {
			case e := <-events:
				if !e.Destroyed {
					t.Fatalf("expected lifecycle event: %+v", e)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-done:
				t.Fatalf("close substituted for destroy reply: %v", err)
			default:
			}
			switch mode {
			case "confirmed":
				respond(t, p, wireBytes(t, "020001004203034a01"))
			case "wrong-id":
				respond(t, p, wireBytes(t, "020001004204034a01"))
			case "false":
				respond(t, p, wireBytes(t, "020001004203034a00"))
			case "disconnect":
				p.Close()
			}
			err := <-done
			if mode == "confirmed" {
				check(t, err)
			} else if !errors.Is(err, ErrUncertain) {
				t.Fatalf("expected uncertain destroy: %v", err)
			}
			if !q.Closed() {
				t.Fatal("reused destroyed queue generation")
			}
		})
	}
}

func TestQueueCorruptReply(t *testing.T) {
	for _, poll := range []bool{false, true} {
		w, p := openTestWatch(t, make(chan Event, 1))
		q := &Queue{w: w}
		done := make(chan error, 1)
		go func() { _, err := q.Read(t.Context(), false, poll); done <- err }()
		expectRequest(t, p, "07350a004203")
		// A null POF element in a present result is not an empty queue.
		respond(t, p, wireBytes(t, "07000a004203034c0d158a0d01004200014c02156440"))
		err := <-done
		if err == nil || errors.Is(err, ErrUncertain) != poll {
			t.Fatalf("poll=%v outcome %v", poll, err)
		}
		expectClosed(t, p)
	}
}
