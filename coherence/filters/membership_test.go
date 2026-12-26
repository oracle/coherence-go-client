/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package filters

import (
	"encoding/json"
	"testing"
)

func TestMembershipControls(t *testing.T) {
	if MaskAll != 7 || MaskUpdatedEntered != 8 || MaskUpdatedLeft != 16 || MaskUpdatedWithin != 32 {
		t.Fatal("unexpected Java event masks")
	}
	for mask, label := range map[MapEventMask]string{MaskUpdatedEntered: "UPDATED_ENTERED", MaskUpdatedLeft: "UPDATED_LEFT", MaskUpdatedWithin: "UPDATED_WITHIN", MaskAll: "ALL"} {
		if mask.String() != label {
			t.Fatalf("mask %d is %s", mask, mask)
		}
	}
	keys := []string{"a", "b"}
	f := InKeySet(Always(), keys...)
	keys[0] = "changed"
	for _, tc := range []struct {
		f    Filter
		want string
	}{
		{f, `{"@class":"util.filter.InKeySetFilter","filter":{"@class":"util.filter.AlwaysFilter"},"keys":["a","b"]}`},
		{InKeySet[string](nil), `{"@class":"util.filter.InKeySetFilter","filter":{"@class":"util.filter.AlwaysFilter"},"keys":[]}`},
		{NewEventFilter(MaskUpdatedLeft|MaskDeleted, Always()), `{"@class":"util.filter.MapEventFilter","filter":{"@class":"util.filter.AlwaysFilter"},"mask":20}`},
		{NewEventFilter(MaskUpdatedEntered|MaskUpdatedWithin|MaskInserted, Always()), `{"@class":"util.filter.MapEventFilter","filter":{"@class":"util.filter.AlwaysFilter"},"mask":41}`},
	} {
		data, err := json.Marshal(tc.f)
		if err != nil || string(data) != tc.want {
			t.Fatalf("got %s want %s: %v", data, tc.want, err)
		}
	}
	if !IsQueryOnly(f) || !IsQueryOnly(NewEventFilter(MaskAll, f)) || IsQueryOnly(Always()) {
		t.Fatal("wrong query-only classification")
	}
}
