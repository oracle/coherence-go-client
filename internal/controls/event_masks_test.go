/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package controls

import (
	"fmt"
	"testing"
)

func eventMaskFrame(name, mask, origin string) string {
	data := `{"@class":"` + name + `"`
	if mask != "" {
		data += `,"mask":` + mask
	}
	if origin != "" {
		data += `,"syntheticMask":` + origin
	}
	return data + `}`
}

func TestFinalEventMasks(t *testing.T) {
	for _, prefix := range []string{"", "util."} {
		for _, name := range []string{"filter.MapEventFilter", "filter.CacheEventFilter"} {
			for _, mask := range []string{"1", "7", "63", "", "0", "-1", "64", "65", "2147483648", "1.5", `"1"`, "true", "null"} {
				valid := mask == "1" || mask == "7" || mask == "63"
				root := eventMaskFrame(prefix+name, mask, "3")
				transformed := `{"@class":"util.filter.MapEventTransformerFilter","filter":` + root + `,"transformer":{"@class":"util.transformer.SemiLiteEventTransformer"}}`
				for i, data := range []string{root, transformed} {
					t.Run(fmt.Sprintf("%s%s/%s/%d", prefix, name, mask, i), func(t *testing.T) {
						if err := ValidateJSON([]byte(data), "event"); (err == nil) != valid {
							t.Fatalf("valid=%v err=%v", valid, err)
						}
						if err := ValidateJSON([]byte(data), "filter"); err == nil {
							t.Fatal("event accepted in entry role")
						}
					})
				}
			}
		}
	}
	for _, origin := range []string{"1", "2", "3", "", "0", "-1", "4", "1.5", `"1"`, "true", "null"} {
		data := eventMaskFrame("util.filter.CacheEventFilter", "7", origin)
		valid := origin == "1" || origin == "2" || origin == "3"
		if err := ValidateJSON([]byte(data), "event"); (err == nil) != valid {
			t.Errorf("origin=%s valid=%v err=%v", origin, valid, err)
		}
	}
	for _, data := range []string{
		`{"@class":"example.CustomEvent","mask":null,"payload":{"@class":"filter.MapEventFilter","mask":0}}`,
		`{"@class":"filter.MapEventFilter","mask":7,"filter":{"@class":"filter.AlwaysFilter"}}`,
		`{"@class":"filter.ValueChangeEventFilter","extractor":{"@class":"extractor.IdentityExtractor"}}`,
	} {
		if err := ValidateJSON([]byte(data), "event"); err != nil {
			t.Fatal(err)
		}
	}
}
