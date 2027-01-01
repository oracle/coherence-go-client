/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
)

func TestExtendPendingFillAcrossGap(t *testing.T) {
	s, err := configuredSession(t.Context(), WithTransport(TransportExtend), WithPlainText(), WithFormat("pof"), WithAddress("127.0.0.1:7777"))
	if err != nil {
		t.Fatal(err)
	}
	bc := newBaseClient[string, int32](s, "counts", "pof", s.sessOpts, &CacheOptions{NearCacheOptions: &NearCacheOptions{HighUnits: 10}})
	bc.extend = &extend.Handle{}
	bc.extendSource = &NamedCacheClient[string, int32]{baseClient: bc}
	r := bc.listenerState().recovery
	original, next := newListenerStream(), newListenerStream()
	r.stream = &original
	_, fill, owner := bc.reserveNear(bc.nearGeneration(), "pending", nil)
	if !owner || fill == nil {
		t.Fatal("missing reservation")
	}
	old := int32(41)
	fill.value = &old
	fill.frame, err = bc.valueSerializer.Serialize(old)
	if err != nil {
		t.Fatal(err)
	}
	close(original.done)
	if bc.nearGeneration() != nil {
		t.Fatal("admitted fills after receive stopped")
	}
	bc.listenerGap()
	r.gap = make(chan struct{})
	r.stream = &next
	if bc.nearGeneration() != nil {
		t.Fatal("opened before restore ACK")
	}
	close(r.gap)
	r.gap = nil
	bc.listenerReady()
	_, replacement, ok := bc.reserveNear(bc.nearGeneration(), "pending", nil)
	if !ok || replacement == nil {
		t.Fatal("missing replacement reservation")
	}
	bc.finishNear(t.Context(), "pending", fill, true)
	if bc.nearCache.Size() != 0 || bc.nearCache.fills["pending"] != replacement {
		t.Fatal("late fill escaped its generation")
	}
	replacement.frame = fill.frame
	replacement.value = &old
	bc.receiveExtend(extend.Event{Truncated: true})
	bc.finishNear(t.Context(), "pending", replacement, true)
	if bc.nearCache.Size() != 0 {
		t.Fatal("truncate admitted a pending fill")
	}
}
