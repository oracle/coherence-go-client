/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"fmt"
	"slices"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

// Pin the actual public write request independently of storage conversion.
// A successful Complete alone does not establish the stored keys or values
// on servers affected by oracle/coherence#255.
func TestBinaryPutAllWire(t *testing.T) {
	s, calls := scriptedSession(t, "v1", false, nil, WithFormat("pof"))
	s.pofCodec = pof.NewCodec(nil)
	m, err := GetNamedMap[any, int32](s, "binary-keys")
	if err != nil {
		t.Fatal(err)
	}
	entries := map[any]int32{"one": 11, pof.BinaryKey("\x00\xff"): 12}
	for _, put := range []func() error{
		func() error { return m.PutAll(t.Context(), entries) },
		func() error { return m.PutAllWithExpiry(t.Context(), entries, 0) },
	} {
		done := runListenerOp(put)
		call := receiveListener(t, calls)
		var req v1.PutAllRequest
		if call.request != v1.NamedCacheRequestType_PutAll || call.payload.UnmarshalTo(&req) != nil || req.Ttl == nil || req.GetTtl() != 0 {
			t.Fatalf("expected a default-expiry PutAll request, got %v %v", call.request, &req)
		}
		var pairs []string
		for _, entry := range req.Entries {
			pairs = append(pairs, fmt.Sprintf("%x=%x", entry.Key, entry.Value))
		}
		slices.Sort(pairs)
		if !slices.Equal(pairs, []string{"154c0200ff=15410c", "154e036f6e65=15410b"}) {
			t.Fatalf("unexpected POF key/value pairs %v", pairs)
		}
		call.send(t, "ack")
		requireListenerSuccess(t, done)
	}
}
