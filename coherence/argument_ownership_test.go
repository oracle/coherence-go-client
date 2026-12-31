/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	"testing"
)

func TestArgumentOwnership(t *testing.T) {
	id := extractors.Identity[int32]()
	parts := []filters.Filter{filters.Equal(id, int32(7)), filters.Never()}
	values := []int32{7, 12}
	args := []any{int32(7), nil, "last"}
	controls := []any{filters.All(parts...), filters.Any(parts...), filters.In(id, values), filters.ContainsAny(id, values...), filters.ContainsAll(id, values...)}
	methods := []any{processors.InvokeAccessor("lookup", args...), processors.InvokeMutator("update", args...)}
	json := NewSerializer[any]("json")
	codec := pof.NewCodec(nil)
	for _, item := range append(controls, methods...) {
		t.Run("snapshot", func(t *testing.T) {
			before, err := json.Serialize(item)
			if err != nil {
				t.Fatal(err)
			}
			var wire []byte
			if _, ok := item.(filters.Filter); ok {
				wire, err = codec.MarshalControl(item)
				if err != nil {
					t.Fatal(err)
				}
			}
			t.Parallel()
			after, err := json.Serialize(item)
			if err != nil || !bytes.Equal(before, after) {
				t.Errorf("changed %T: %s => %s (%v)", item, before, after, err)
			}
			if wire != nil {
				got, err := codec.MarshalControl(item)
				if err != nil || !bytes.Equal(wire, got) {
					t.Errorf("changed POF %T (%v)", item, err)
				}
			}
		})
	}
	parts[0], values[0], args[0] = filters.Always(), 31, "reused"
}
