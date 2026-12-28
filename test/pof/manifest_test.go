/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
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

// Structural forwarding uses no type registry, including for Java-only
// control objects and results that a typed cache would not materialize.
func TestForwardJavaFrames(t *testing.T) {
	pack, err := pofvectors.Load()
	if err != nil {
		t.Fatal(err)
	}
	check := func(name, wire string) {
		t.Helper()
		frame := aggregateHex(t, wire)
		v, err := pof.NewRawValue(frame)
		if err != nil || !bytes.Equal(v.Bytes(), frame) {
			t.Fatalf("%s: %x: %v", name, frame, err)
		}
	}
	for _, v := range pack.Vectors {
		check(v.ID, v.FramedHex)
	}
	for _, v := range pack.Portable.Vectors {
		check(v.ID, v.FramedHex)
	}
	count := len(pack.Vectors) + len(pack.Portable.Vectors)
	for _, suite := range [][]byte{controlFrames, queryFrames, aggregationFrames, processorFrames, vectorFrames, pathFrames, betweenFrames, comparatorFrames} {
		for line := range strings.Lines(string(suite)) {
			name, wire, _ := strings.Cut(strings.TrimSpace(line), " ")
			check(name, wire)
			count++
		}
	}
	if count != 228 || len(pack.Invalid) != 5 {
		t.Fatal("unexpected frame count", count, len(pack.Invalid))
	}
	for _, v := range pack.Invalid {
		if _, err := pof.NewRawValue(aggregateHex(t, v.FramedHex)); err == nil {
			t.Fatal("accepted invalid frame", v.ID)
		}
	}
}
