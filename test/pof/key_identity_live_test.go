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
	for _, store := range []string{"pof", "java"} {
		t.Run("json/"+store, func(t *testing.T) { liveJSONKeyIdentity(t, address, store) })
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

// A dynamic JSON observer must not turn an update to 2^53+1 into a
// refresh, invalidation or key callback for its exactly representable neighbor.
func liveJSONKeyIdentity(t *testing.T, address, store string) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	g := gomega.NewWithT(t)
	open := func() *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		t.Cleanup(s.Close)
		checkNegotiated(t, s, "json")
		return s
	}
	const high = int64(1<<53 + 1)
	const low = float64(high - 1)
	name := store + "-json-keys-" + uuid.NewString()
	writer, err := coherence.GetNamedMap[int64, int32](open(), name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer writer.Destroy(ctx)
	_, err = writer.Put(ctx, high, 42)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	observer, err := coherence.GetNamedMap[any, int32](open(), name, coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 10}))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	view, err := coherence.NewContinuousQueryCache(ctx, observer, filters.Always())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer view.Close()
	g.Expect(view.Snapshot()).To(gomega.Equal(map[any]int32{high: 42}))
	_, err = writer.Put(ctx, high-1, 7)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Eventually(view.Snapshot, 8*time.Second).Should(gomega.Equal(map[any]int32{high: 42, low: 7}))

	events := make(chan string, 12)
	listen := func(tag string) coherence.MapListener[any, int32] {
		return coherence.NewMapListener[any, int32]().OnUpdated(func(e coherence.MapEvent[any, int32]) {
			key, err := e.Key()
			if err != nil || key == nil || *key != high {
				tag = "wrong key"
			}
			events <- tag
		})
	}
	g.Expect(observer.AddKeyListener(ctx, listen("high"), high)).To(gomega.Succeed())
	g.Expect(observer.AddKeyListener(ctx, listen("low"), low)).To(gomega.Succeed())
	g.Expect(observer.AddListener(ctx, listen("all"))).To(gomega.Succeed())
	reader, err := coherence.NewNearReader(ctx, observer)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer reader.Close()
	for range 2 {
		g.Expect(observer.Get(ctx, low)).To(gomega.HaveValue(gomega.Equal(int32(7))))
		g.Expect(reader.Get(ctx, low)).To(gomega.HaveValue(gomega.Equal(int32(7))))
	}
	for _, value := range []int32{55, 56} {
		_, err = writer.Put(ctx, high, value)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		var first, second string
		g.Eventually(events, 8*time.Second).Should(gomega.Receive(&first))
		g.Eventually(events, 8*time.Second).Should(gomega.Receive(&second))
		g.Expect([]string{first, second}).To(gomega.ConsistOf("high", "all"))
	}
	g.Eventually(view.Snapshot, 8*time.Second).Should(gomega.Equal(map[any]int32{high: 56, low: 7}))
	g.Expect(observer.Get(ctx, low)).To(gomega.HaveValue(gomega.Equal(int32(7))))
	g.Expect(reader.Get(ctx, low)).To(gomega.HaveValue(gomega.Equal(int32(7))))
	g.Expect(observer.GetNearCacheStats().GetCacheHits()).To(gomega.Equal(int64(2)))
	g.Expect(reader.Stats().GetCacheHits()).To(gomega.Equal(int64(2)))
	g.Expect(writer.Get(ctx, high-1)).To(gomega.HaveValue(gomega.Equal(int32(7))))
	rows := make(map[any]int32)
	for row := range observer.GetAll(ctx, []any{low, high}) {
		g.Expect(row.Err).NotTo(gomega.HaveOccurred())
		rows[row.Key] = row.Value
	}
	g.Expect(rows).To(gomega.Equal(map[any]int32{high: 56, low: 7}))
}
