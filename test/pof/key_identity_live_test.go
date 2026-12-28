/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLiveKeyIdentity(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	g := gomega.NewWithT(t)
	session := func(write func(*pof.Writer, compositeKey)) *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(),
			coherence.WithFormat("pof"), coherence.WithPOFRegistry(keyRegistry(t, write)))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		t.Cleanup(s.Close)
		checkNegotiated(t, s, "pof")
		return s
	}
	// POF storage retains the two distinct encodings of the same logical ID.
	name := "pof-key-identity-" + uuid.NewString()
	boxed, err := coherence.GetNamedCache[compositeKey, string](session(writeBoxedComposite), name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	reader := session(writeComposite)
	primitive, err := coherence.GetNamedCache[compositeKey, string](reader, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	raw, err := coherence.GetNamedMap[compositeKey, pof.RawValue](reader, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	for _, n := range []int64{0, 1} {
		key := compositeKey{"west", n}
		_, err = boxed.Put(ctx, key, "boxed")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		checkSingleKey(t, ctx, boxed, key)
		checkForeignKey(t, ctx, primitive)
		checkForeignKey(t, ctx, raw)
		old, err := boxed.Remove(ctx, key)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(old).To(gomega.HaveValue(gomega.Equal("boxed")))
	}

	// A larger ID has identical bytes in both schemas. The same session
	// must remain usable after rejecting the incompatible responses.
	key := compositeKey{"west", 42}
	_, err = boxed.Put(ctx, key, "shared")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	checkSingleKey(t, ctx, primitive, key)
	checkSingleKey(t, ctx, raw, key)
	old, err := primitive.Remove(ctx, key)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(old).To(gomega.HaveValue(gomega.Equal("shared")))
}

func checkSingleKey[V any](t *testing.T, ctx context.Context, m coherence.NamedMap[compositeKey, V], want compositeKey) {
	t.Helper()
	var keys []compositeKey
	for key, err := range coherence.StreamKeys(ctx, m, filters.Always()) {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	if len(keys) != 1 || keys[0] != want {
		t.Fatalf("keys %v, want %v", keys, want)
	}
}

func checkForeignKey[V any](t *testing.T, ctx context.Context, m coherence.NamedMap[compositeKey, V]) {
	t.Helper()
	check := func(path string, err error) {
		t.Helper()
		if !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("%s: expected incompatible key error, got %v", path, err)
		}
	}
	var keyErr, entryErr error
	for _, err := range coherence.StreamKeys(ctx, m, filters.Always()) {
		check("stream keys", err)
		keyErr = err
	}
	for _, err := range coherence.StreamEntries(ctx, m, filters.Always()) {
		check("stream entries", err)
		entryErr = err
	}
	if keyErr == nil || entryErr == nil {
		t.Fatal("stream omitted incompatible key")
	}
	keys := m.KeySet(ctx)
	if row := <-keys; row == nil || !errors.Is(row.Err, pof.ErrUnsupported) || <-keys != nil {
		t.Fatalf("paged keys: %+v", row)
	}
	entries := m.EntrySet(ctx)
	if row := <-entries; row == nil || !errors.Is(row.Err, pof.ErrUnsupported) || <-entries != nil {
		t.Fatalf("paged entries: %+v", row)
	}
}
