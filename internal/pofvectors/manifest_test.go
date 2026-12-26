/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pofvectors

import (
	"bytes"
	"testing"
)

func TestManifestPin(t *testing.T) {
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
	changed := bytes.Clone(manifest)
	// Even a change to insignificant whitespace must invalidate the pin.
	changed = append(changed, ' ')
	if _, err := parse(changed); err == nil {
		t.Fatal("accepted a modified manifest")
	}
}
