/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
)

// The single-key request uses a collection selector. A processor may omit
// its result, but a returned row must identify the key we actually sent.
func validateInvokeKey(format string, sent, got []byte) error {
	if len(got) > 0 && bytes.Equal(sent, got) {
		return nil
	}
	if format == "pof" {
		return fmt.Errorf("%w: missing or unexpected Invoke key", pof.ErrUnsupported)
	}
	// JSON servers can escape a string differently. Compare the normalized
	// tokens without discarding field order, type tags or numeric precision.
	if len(sent) > 1 && len(got) > 1 && got[0] == jsonSerializationPrefix && json.Valid(got[1:]) {
		token, err := jsonkey.Normalize(bytes.TrimSpace(got[1:]))
		if err == nil && bytes.Equal(sent[1:], token) {
			return nil
		}
	}
	return fmt.Errorf("%w: missing or unexpected Invoke key", ErrInvalidJSONKey)
}
