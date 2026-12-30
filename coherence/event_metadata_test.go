/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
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

// A synthetic delete can be an expiry or an eviction. Neither the
// synthetic bit nor the absence of v0 expiry metadata keeps a front hot.
func TestNearDeleteMetadata(t *testing.T) {
	formats := []string{"json", "pof"}
	for _, format := range formats {
		for _, strategy := range []InvalidationStrategyType{ListenAll, ListenAllInvalidate, ListenPresent, ListenAuto} {
			bc := &baseClient[string, int32]{format: format, keySerializer: NewSerializer[string]("json"), valueSerializer: NewSerializer[int32]("json")}
			if format == "pof" {
				codec := pof.NewCodec(nil)
				bc.keySerializer = pof.NewKeySerializer[string](codec)
				bc.valueSerializer = pof.NewSerializer[int32](codec)
			}
			bc.initNearCache(&NearCacheOptions{HighUnits: 4, InvalidationStrategy: strategy})
			m := &NamedMapClient[string, int32]{baseClient: bc}
			key, err := bc.keySerializer.Serialize("resident")
			if err != nil {
				t.Fatal(err)
			}
			for _, synthetic := range []bool{false, true} {
				for i, event := range []*mapEvent[string, int32]{
					newMapEvent(m, &v0.MapEventResponse{Id: 3, Key: key, Synthetic: synthetic}),
					newMapEventV1(m, &v1.MapEventMessage{Id: 3, Key: key, Synthetic: synthetic}),
					newMapEventV1(m, &v1.MapEventMessage{Id: 3, Key: key, Synthetic: synthetic, Expired: true}),
				} {
					front := bc.nearCache
					front.Put("resident", 7)
					front.Put("sibling", 9)
					if front.Size() != 2 {
						t.Fatalf("cold control: %s %v", format, strategy)
					}
					if err := processNearCacheEvent(front, event); err != nil {
						t.Fatal(err)
					}
					sibling := front.Get("sibling")
					if front.Get("resident") != nil || sibling == nil || *sibling != 9 || front.Size() != 1 {
						t.Fatalf("wrong resident set: %s, strategy %v, synthetic=%v, case %d", format, strategy, synthetic, i)
					}
				}
			}
		}
	}
}
