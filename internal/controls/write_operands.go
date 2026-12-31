/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package controls

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
)

// A custom marshaler can emit the same processor classes as the factories.
// Inspect only their wire operands, without invoking application code again.
func checkWriteOperands(name string, fields map[string]json.RawMessage) error {
	switch name {
	case "processor.VersionedPut":
		if missingProposal(fields["value"]) {
			return errors.New("VersionedPut requires a non-null proposal")
		}
		return nil
	case "processor.ConditionalPutAll", "processor.VersionedPutAll":
	default:
		return nil
	}
	entries, err := controlFields(fields["entries"])
	if err != nil {
		return fmt.Errorf("%s entries: %w", name, err)
	}
	var rows []json.RawMessage
	if err = json.Unmarshal(entries["entries"], &rows); err != nil || rows == nil {
		return fmt.Errorf("%s requires an entries array", name)
	}
	seen := make(map[string]struct{}, len(rows))
	for i, raw := range rows {
		row, err := controlFields(raw)
		if err != nil {
			return fmt.Errorf("%s row %d: %w", name, i, err)
		}
		id, err := jsonkey.Normalize(row["key"])
		if err != nil {
			return fmt.Errorf("%s row %d: %w", name, i, err)
		}
		if _, ok := seen[string(id)]; ok {
			return fmt.Errorf("%s row %d: %w: duplicate target", name, i, jsonkey.ErrInvalid)
		}
		seen[string(id)] = struct{}{}
		if row["value"] == nil || name == "processor.VersionedPutAll" && missingProposal(row["value"]) {
			return fmt.Errorf("%s row %d requires a proposal", name, i)
		}
	}
	return nil
}
func missingProposal(raw json.RawMessage) bool {
	return len(raw) == 0 || bytes.Equal(raw, []byte("null"))
}
