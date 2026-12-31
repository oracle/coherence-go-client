/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestRequiredExtractor(t *testing.T) {
	type holder struct {
		extractors.ValueExtractor[any, int32]
	}
	var absent *holder
	codec := pof.NewCodec(nil)
	m := invalidateTestMap(t, NearCacheOptions{HighUnits: 4})
	bc := m.getBaseClient()
	bc.nearCache.Put(1, "kept")
	bc.client = &nearTestClient{}
	for _, p := range []f.Filter{
		f.Equal[int32](nil, 0), f.IsNil[int32](absent), f.IsNotNil[string](nil),
		f.In[int32](absent, []int32{1}), f.ContainsAll[int32](nil, 1), f.ContainsAny[int32](absent),
		f.Contains[int32](nil, 1), f.Like(nil, "a%", false), f.Regex(nil, ".*"),
		f.Between[int32](absent, 1, 2), f.Not(f.Any(f.Always(), f.Greater[int32](nil, 1))),
	} {
		if _, err := json.Marshal(p); err == nil {
			t.Errorf("JSON accepted %T", p)
			continue
		}
		if _, err := codec.MarshalControl(p); err == nil {
			t.Errorf("POF accepted %T", p)
		}
		proc := processors.Nop().AndThen(processors.ConditionalPut(p, 0))
		if _, err := Invoke[int, string, any](t.Context(), m, 1, proc); err == nil {
			t.Error("accepted nested processor")
		}
		if err := InvokeAllFilterBlind(t.Context(), m, p, processors.Nop()); err == nil {
			t.Error("accepted selector")
		}
	}
	if bc.nearCache.Get(1) == nil {
		t.Fatal("invalid request evicted the resident")
	}
	id := extractors.Identity[any]()
	for _, pred := range []f.Filter{f.In(id, nil), f.ContainsAny(id), f.ContainsAll(id)} {
		raw, err := json.Marshal(pred)
		if err != nil || !bytes.Contains(raw, []byte(`"value":[]`)) {
			t.Errorf("%s: %v", raw, err)
		}
	}
	raw, err := json.Marshal(f.Equal(id, nil))
	if err != nil || !bytes.Contains(raw, []byte(`"value":null`)) {
		t.Fatalf("lost null comparison: %s %v", raw, err)
	}
}
