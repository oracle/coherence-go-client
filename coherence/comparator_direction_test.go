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

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestComparatorDirection(t *testing.T) {
	id := e.Identity[int32]()
	codec := pof.NewCodec(nil)
	for _, tc := range []struct {
		ascending   bool
		query, rank string
	}{
		{true, "SafeComparator", "InverseComparator"},
		{false, "InverseComparator", "SafeComparator"},
	} {
		safe := e.NewSafeComparator(id, tc.ascending)
		other := e.ExtractorComparator(id, tc.ascending)
		check := func(v any, name string) {
			t.Helper()
			frame, err := json.Marshal(v)
			if err != nil || !bytes.Contains(frame, []byte(`"@class":"util.comparator.`+name+`"`)) {
				t.Errorf("expected %s in %s (%v)", name, frame, err)
			}
		}
		check(safe, tc.query)
		check(other, tc.query)
		check(a.TopN[int32, int32](id, tc.ascending, 3), tc.rank)
		want, err := codec.MarshalControl(other)
		if err != nil {
			t.Fatal(err)
		}
		got, err := codec.MarshalControl(safe)
		if err != nil || !bytes.Equal(want, got) {
			t.Errorf("ascending=%t POF %x vs %x (%v)", tc.ascending, got, want, err)
		}
	}
}
