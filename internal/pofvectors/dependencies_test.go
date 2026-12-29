/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pofvectors

import (
	"os/exec"
	"strings"
	"testing"
)

// Check the production import graph separately from the interoperability
// tests, which intentionally use the client and generated messages.
func TestCodecDependencies(t *testing.T) {
	const root = "github.com/oracle/coherence-go-client/v2/"
	const codec = root + "coherence/pof"
	out, err := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", codec).Output()
	if err != nil {
		t.Fatalf("go list failed with %v\n%s", err, out)
	}
	for dep := range strings.FieldsSeq(string(out)) {
		if dep != codec && dep != root+"internal/pofwire" {
			t.Errorf("POF codec unexpectedly depends on %s", dep)
		}
	}
}
