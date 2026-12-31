/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package controls

import (
	"encoding/json"
	"fmt"
)

// Event masks describe subscriptions, not the flags of incoming event IDs.
func checkEventMasks(name string, fields map[string]json.RawMessage) error {
	if name != "filter.MapEventFilter" && name != "filter.CacheEventFilter" {
		return nil
	}
	if err := eventMask(fields, "mask", 0x3f); err != nil {
		return err
	}
	if name == "filter.CacheEventFilter" {
		return eventMask(fields, "syntheticMask", 3)
	}
	return nil
}

func eventMask(fields map[string]json.RawMessage, field string, bits int32) error {
	var value int32
	if json.Unmarshal(fields[field], &value) != nil || value <= 0 || value&^bits != 0 {
		return fmt.Errorf("invalid JSON event %s", field)
	}
	return nil
}
