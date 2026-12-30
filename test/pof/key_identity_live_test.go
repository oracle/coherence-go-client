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
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

func TestLiveKeyIdentity(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	for _, store := range []string{"pof", "java"} {
		t.Run("json-bulk/"+store, func(t *testing.T) { liveJSONBulk(t, address, store) })
		t.Run("json/"+store, func(t *testing.T) { liveJSONKeyIdentity(t, address, store) })
		t.Run("json-wrapper/"+store, func(t *testing.T) {
			checkJSONKeyMapping[string, any](t, address, store, "pof", "1", "1", pof.BigIntegerOf(1))
		})
		t.Run("json-schema/"+store, func(t *testing.T) {
			type oldKey struct {
				ID int32 `json:"id"`
			}
			type newKey struct {
				ID     int32  `json:"id"`
				Tenant string `json:"tenant,omitempty"`
			}
			checkJSONKeyMapping(t, address, store, "json", oldKey{1}, newKey{1, ""}, newKey{1, "east"})
		})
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
		checkForeignKey(t, ctx, primitive, pof.ErrUnsupported)
		checkForeignKey(t, ctx, raw, pof.ErrUnsupported)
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

func checkForeignKey[K comparable, V any](t *testing.T, ctx context.Context, m coherence.NamedMap[K, V], want error) {
	t.Helper()
	check := func(path string, err error) {
		t.Helper()
		if !errors.Is(err, want) {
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
	if row := <-keys; row == nil || !errors.Is(row.Err, want) || <-keys != nil {
		t.Fatalf("paged keys: %+v", row)
	}
	entries := m.EntrySet(ctx)
	if row := <-entries; row == nil || !errors.Is(row.Err, want) || <-entries != nil {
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

// The two writer keys address distinct rows. The reader must reject the
// incompatible one even if its own key is absent during the initial scan.
func checkJSONKeyMapping[K, W comparable](t *testing.T, address, store, format string, key K, compatible, foreign W) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	g := gomega.NewWithT(t)
	open := func(format string) *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		t.Cleanup(s.Close)
		checkNegotiated(t, s, format)
		return s
	}
	name := store + "-key-schema-" + uuid.NewString()
	writer, err := coherence.GetNamedMap[W, int32](open(format), name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer writer.Destroy(ctx)
	reader, err := coherence.GetNamedMap[K, int32](open("json"), name, coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 10}))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	put := func(k W, value int32) {
		_, err := writer.Put(ctx, k, value)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	put(foreign, 42)
	g.Expect(reader.Get(ctx, key)).To(gomega.BeNil())
	checkForeignKey(t, ctx, reader, coherence.ErrInvalidJSONKey)
	id := extractors.Identity[int32]()
	reduce := aggregators.Reduce[K](id)
	single, err := coherence.Aggregate(ctx, reader, reduce)
	g.Expect(single).To(gomega.BeNil())
	g.Expect(err).To(gomega.MatchError(coherence.ErrInvalidJSONKey))
	bad, err := coherence.NewContinuousQueryCache(ctx, reader, filters.Always())
	if bad != nil {
		bad.Close()
	}
	g.Expect(bad).To(gomega.BeNil())
	g.Expect(errors.Is(err, coherence.ErrInvalidJSONKey)).To(gomega.BeTrue(), "view error: %v", err)

	// ListenAll must discard a resident value on an unreadable event.
	// The all-keys listener sees the key error. Only the compatible update
	// may reach the listener registered for the reader's key.
	inserted := make(chan struct{}, 1)
	updates := make(chan string, 8)
	listener := func(tag string) coherence.MapListener[K, int32] {
		return coherence.NewMapListener[K, int32]().OnUpdated(func(e coherence.MapEvent[K, int32]) {
			k, err := e.Key()
			switch {
			case errors.Is(err, coherence.ErrInvalidJSONKey) && k == nil:
				updates <- tag + "-invalid"
			case err == nil && k != nil && *k == key:
				updates <- tag
			default:
				updates <- tag + "-unexpected"
			}
		})
	}
	g.Expect(reader.AddKeyListener(ctx, listener("key"), key)).To(gomega.Succeed())
	all := listener("all").OnInserted(func(e coherence.MapEvent[K, int32]) {
		if k, err := e.Key(); err == nil && k != nil && *k == key {
			inserted <- struct{}{}
		}
	})
	g.Expect(reader.AddListener(ctx, all)).To(gomega.Succeed())
	put(compatible, 7)
	g.Eventually(inserted, 8*time.Second).Should(gomega.Receive())
	for _, op := range []aggregators.Aggregator[aggregators.AggregationResult[K, int32]]{reduce, aggregators.Priority(0, 0, 0, reduce)} {
		pair, err := coherence.Aggregate(ctx, reader, op)
		g.Expect(pair).To(gomega.BeNil())
		g.Expect(err).To(gomega.MatchError(coherence.ErrInvalidJSONKey))
	}
	multi, err := coherence.Aggregate(ctx, reader, aggregators.Reducer[K](extractors.MultiOf(id, id)))
	g.Expect(multi).To(gomega.BeNil())
	// The same historical JSON conversion that rejects list group
	// labels can fail on a list value before any reducer keys arrive.
	if store == "pof" && err != nil && knownTupleError(reader.GetSession().GetProtocolVersion() == 0, err) {
		t.Log("Verified mixed-format reducer list serialization failure")
	} else {
		g.Expect(err).To(gomega.MatchError(coherence.ErrInvalidJSONKey))
	}
	if format == "json" {
		full, err := coherence.Aggregate(ctx, reader, aggregators.Reduce[W](id))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(full.Entries).To(gomega.ConsistOf(aggregators.Entry[W, int32]{Key: foreign, Value: 42}, aggregators.Entry[W, int32]{Key: compatible, Value: 7}))
	}
	g.Expect(coherence.Aggregate(ctx, reader, aggregators.Count())).To(gomega.HaveValue(gomega.Equal(int64(2))))
	for range 2 {
		g.Expect(reader.Get(ctx, key)).To(gomega.HaveValue(gomega.Equal(int32(7))))
	}
	g.Expect(reader.GetNearCacheStats().GetCacheHits()).To(gomega.Equal(int64(1)))
	put(foreign, 52)
	g.Eventually(updates, 8*time.Second).Should(gomega.Receive(gomega.Equal("all-invalid")))
	g.Eventually(reader.GetNearCacheStats().Size, 8*time.Second).Should(gomega.BeZero())
	g.Expect(reader.Get(ctx, key)).To(gomega.HaveValue(gomega.Equal(int32(7))))
	g.Expect(writer.Get(ctx, foreign)).To(gomega.HaveValue(gomega.Equal(int32(52))))
	_, err = writer.Remove(ctx, foreign)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	put(compatible, 8)
	var a, b string
	g.Eventually(updates, 8*time.Second).Should(gomega.Receive(&a))
	g.Eventually(updates, 8*time.Second).Should(gomega.Receive(&b))
	g.Expect([]string{a, b}).To(gomega.ConsistOf("key", "all"))
	view, err := coherence.NewContinuousQueryCache(ctx, reader, filters.Always())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer view.Close()
	g.Expect(view.Snapshot()).To(gomega.Equal(map[K]int32{key: 8}))
	g.Expect(reader.Get(ctx, key)).To(gomega.HaveValue(gomega.Equal(int32(8))))
}

func liveJSONBulk(t *testing.T, address, store string) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	g := gomega.NewWithT(t)
	s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer s.Close()
	checkNegotiated(t, s, "json")

	const high = int64(1<<53 + 1)
	scalars := map[any]int32{true: 1, false: 2, float64(1): 3, "1": 4, float64(0): 5, "": 6, float64(high - 1): 7, high: 8}
	checkJSONBulk(t, ctx, s, store, scalars, []any{int64(1), int32(1), high, "absent"})
	type compound struct {
		ID     int64     `json:"id"`
		Tenant string    `json:"tenant,omitempty"`
		Tags   [2]string `json:"tags"`
	}
	tags := [2]string{"a<", "日本"}
	checkJSONBulk(t, ctx, s, store, map[compound]int32{
		{1, "", tags}: 9, {1, "east", tags}: 10, {1, "west", tags}: 11,
		{high, "east", tags}: 12, {high - 1, "east", tags}: 13,
	}, []compound{{1, "west", tags}, {2, "", tags}})
}

func checkJSONBulk[K comparable](t *testing.T, ctx context.Context, s *coherence.Session, store string, want map[K]int32, extra []K) {
	t.Helper()
	g := gomega.NewWithT(t)
	m, err := coherence.GetNamedMap[K, int32](s, store+"-json-bulk-"+uuid.NewString())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer m.Destroy(ctx)
	g.Expect(m.PutAll(ctx, want)).To(gomega.Succeed())
	keys := make([]K, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	reads := append(keys, extra...)
	check := func(rows <-chan *coherence.StreamedEntry[K, int32]) {
		t.Helper()
		got := make(map[K]int32)
		for row := range rows {
			g.Expect(row.Err).NotTo(gomega.HaveOccurred())
			g.Expect(got).NotTo(gomega.HaveKey(row.Key))
			got[row.Key] = row.Value
		}
		g.Expect(got).To(gomega.Equal(want))
	}
	check(m.GetAll(ctx, reads))
	r, err := coherence.NewNearReader(ctx, m)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer r.Close()
	for range 2 {
		rows, err := r.GetAll(ctx, reads)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(len(want)))
		got := make(map[K]int32)
		for _, row := range rows {
			g.Expect(row.Value).NotTo(gomega.BeNil())
			got[row.Key] = *row.Value
		}
		g.Expect(got).To(gomega.Equal(want))
	}
	proc := processors.ExtractWith(extractors.Identity[int32]())
	g.Expect(errors.Is(coherence.InvokeAllKeysBlind(ctx, m, reads, proc), coherence.ErrInvalidJSONKey)).To(gomega.BeTrue())
	_, err = coherence.AggregateKeys(ctx, m, reads, aggregators.Count())
	g.Expect(errors.Is(err, coherence.ErrInvalidJSONKey)).To(gomega.BeTrue())
	check(coherence.InvokeAllKeys[K, int32, int32](ctx, m, keys, proc))
	check(coherence.InvokeAll[K, int32, int32](ctx, m, proc))
	check(m.GetAll(ctx, reads))
}
