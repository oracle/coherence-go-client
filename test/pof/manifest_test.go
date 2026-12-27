/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/oracle/coherence-go-client/v2/internal/pofvectors"
)

// The live test module consumes the same pinned data as the native codec.
// This check runs without a JVM, cluster or network connection.
func TestJavaFixtureSchema(t *testing.T) {
	b, err := os.ReadFile("../../java/coherence-go-test/conformance/fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	var pin struct{ Commit, Revision, SHA256 string }
	if err = json.Unmarshal(b, &pin); err != nil {
		t.Fatal(err)
	}
	if pin.Commit != pofvectors.JavaCommit || pin.Revision != pofvectors.Revision || pin.SHA256 != pofvectors.Digest {
		t.Fatalf("live Java fixture pin differs from offline Go vectors: %+v", pin)
	}
	pack, err := pofvectors.Load()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Java POF fixture source oracle/coherence@%s, manifest SHA-256 %s", pofvectors.JavaCommit, pofvectors.Digest)
	for _, artifact := range pack.Artifacts {
		t.Logf("Java fixture revision %s, CE %s, SHA-256 %s", pack.Revision, artifact.Version, artifact.SHA256)
	}
	// Explicit property IDs are part of the cross-client wire contract.
	type key struct {
		name    string
		version int32
	}
	type schema struct {
		id         int32
		properties []string
	}
	want := map[key]schema{
		{"CompositeKey", 0}: {10001, []string{"tenant String", "id Long"}},
		{"Account", 1}:      {10002, []string{"owner String", "balance Long"}},
		{"Account", 2}:      {10002, []string{"owner String", "balance Long", "currency String"}},
	}
	for _, typ := range pack.Types {
		k := key{typ.Name, typ.Version}
		expected, found := want[k]
		if !found || expected.id != typ.ID || len(expected.properties) != len(typ.Properties) {
			t.Fatalf("unexpected schema for %v: %+v", k, typ)
		}
		for i, p := range typ.Properties {
			if int(p.Index) != i || p.Name+" "+p.Type != expected.properties[i] {
				t.Fatalf("unexpected property for %v at index %d: %+v", k, i, p)
			}
		}
		delete(want, k)
	}
	if len(want) != 0 {
		t.Fatalf("missing schemas %v", want)
	}
}
