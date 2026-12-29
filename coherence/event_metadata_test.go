/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"testing"

	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

func TestEventFlagsIndependentOfPayload(t *testing.T) {
	m := &NamedMapClient[string, int32]{baseClient: &baseClient[string, int32]{valueSerializer: NewSerializer[int32]("json")}}
	for flags := range 8 {
		prime, synth, expired := flags&1 != 0, flags&2 != 0, flags&4 != 0
		bad := []byte("bad-json")
		for version, e := range []MapEvent[string, int32]{
			newMapEvent(m, &v0.MapEventResponse{Id: 2, Priming: prime, Synthetic: synth, NewValue: bad}),
			newMapEventV1(m, &v1.MapEventMessage{Id: 2, Priming: prime, Synthetic: synth, Expired: expired, NewValue: bad}),
		} {
			if _, err := e.NewValue(); err == nil {
				t.Fatal("expected malformed payload")
			}
			if v, err := e.IsPriming(); err != nil || v != prime {
				t.Fatalf("v%d flags %d priming: %v %v", version, flags, v, err)
			}
			if v, err := e.IsSynthetic(); err != nil || v != synth {
				t.Fatalf("v%d flags %d synthetic: %v %v", version, flags, v, err)
			}
			v, err := e.IsExpired()
			if version == 0 && (v || !errors.Is(err, ErrNotSupported)) || version == 1 && (v != expired || err != nil) {
				t.Fatalf("v%d flags %d expired: %v %v", version, flags, v, err)
			}
		}
	}
}
