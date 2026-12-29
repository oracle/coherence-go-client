/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

func TestLiveNearReaders(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split Java fixture")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"pof", "java"} {
			t.Run(format+"/"+store, func(t *testing.T) { liveReaders(t, address, format, store) })
		}
	}
	t.Run("held", func(t *testing.T) { liveReaderFill(t, address) })
}

func liveReaders(t *testing.T, address, format, store string) {
	g := gomega.NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	var pause atomic.Bool
	held, resume := make(chan struct{}), make(chan struct{})
	local, relay := startGapRelay(t, address, func(method string, request bool, _ []byte) {
		if request && (method == v0.NamedCacheService_Events_FullMethodName || method == v1.ProxyService_SubChannel_FullMethodName) && pause.Swap(false) {
			close(held)
			select {
			case <-resume:
			case <-ctx.Done():
			}
		}
	})
	open := func(endpoint string) *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(endpoint), coherence.WithPlainText(), coherence.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		checkNegotiated(t, s, format)
		t.Cleanup(s.Close)
		return s
	}
	session, peer := open(local), open(address)
	if format == "pof" && store == "pof" {
		liveOpaqueReader(t, ctx, session, peer)
	}
	name := store + "-readers-" + uuid.NewString()
	cache, err := coherence.GetNamedCache[string, any](session, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	writer, err := coherence.GetNamedCache[string, any](peer, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(writer.PutAll(ctx, map[string]any{"a": "one", "b": nil})).To(gomega.Succeed())

	events := make(chan string, 10)
	listener := coherence.NewMapListener[string, any]().OnUpdated(func(e coherence.MapEvent[string, any]) {
		if key, err := e.Key(); err == nil && key != nil {
			events <- *key
		}
	})
	g.Expect(cache.AddListenerLite(ctx, listener)).To(gomega.Succeed())
	truncated, destroyed := make(chan struct{}, 1), make(chan struct{}, 1)
	cache.AddLifecycleListener(coherence.NewMapLifecycleListener[string, any]().
		OnTruncated(func(coherence.MapLifecycleEvent[string, any]) { truncated <- struct{}{} }).
		OnDestroyed(func(coherence.MapLifecycleEvent[string, any]) { destroyed <- struct{}{} }))
	first, err := coherence.NewNearReader(ctx, cache, coherence.NearCacheOptions{HighUnits: 1, InvalidationStrategy: coherence.ListenAllInvalidate})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	second, err := coherence.NewNearReader(ctx, cache)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	var raw *coherence.NearReader[string, pof.RawValue]
	if format == "pof" {
		raw, err = coherence.NewEncodedNearReader(ctx, cache)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	read := func(reader *coherence.NearReader[string, any], key string, want any) {
		t.Helper()
		got, err := reader.GetOrDefault(ctx, key, "missing")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(deref(got)).To(gomega.BeEquivalentTo(want))
	}
	read(first, "a", "one")
	read(first, "a", "one")
	g.Expect(first.Stats().GetCacheHits()).To(gomega.Equal(int64(1)))
	g.Expect(second.Stats().Size()).To(gomega.BeZero())
	entries, err := second.GetAll(ctx, []string{"a", "b", "absent"})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	got := make(map[string]any)
	for _, e := range entries {
		got[e.Key] = deref(e.Value)
	}
	g.Expect(got).To(gomega.Equal(map[string]any{"a": "one", "b": nil}))
	null, err := second.GetOrDefault(ctx, "b", "missing")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(null).To(gomega.BeNil())
	read(second, "absent", "missing")
	g.Expect(second.Stats().Size()).To(gomega.Equal(1))
	if raw != nil {
		rows, err := raw.GetAll(ctx, []string{"a", "b", "absent"})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(2))
		frame, err := raw.Get(ctx, "b")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(frame.Bytes()).To(gomega.Equal([]byte{0x15, 0x64}))
		g.Expect(raw.Stats().GetCacheHits()).To(gomega.Equal(int64(1)))
	}

	update := func(value string) {
		t.Helper()
		_, err := writer.Put(ctx, "a", value)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	update("two")
	g.Eventually(events, 5*time.Second).Should(gomega.Receive(gomega.Equal("a")))
	for _, r := range []*coherence.NearReader[string, any]{first, second} {
		g.Expect(r.Stats().GetCacheInvalidations()).To(gomega.Equal(int64(1)))
		read(r, "a", "two")
	}
	_, err = cache.Put(ctx, "a", "local")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(first.Stats().Size() + second.Stats().Size()).To(gomega.BeZero())
	g.Eventually(events, 5*time.Second).Should(gomega.Receive(gomega.Equal("a")))
	read(second, "a", "local")
	if raw != nil {
		g.Expect(raw.Stats().GetCacheInvalidations()).To(gomega.Equal(int64(1)))
		frame, err := raw.Get(ctx, "a")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(frame.Bytes()).To(gomega.Equal([]byte("\x15\x4e\x05local")))
		framed, err := pof.NewRawValue([]byte("\x15\x4e\x04wire"))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		sibling, err := coherence.GetNamedMap[string, pof.RawValue](session, name)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		_, err = sibling.Put(ctx, "a", framed)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(second.Stats().Size()).To(gomega.BeZero())
		g.Eventually(events, 5*time.Second).Should(gomega.Receive(gomega.Equal("a")))
		read(second, "a", "wire")
		sibling.Release()
	}

	// Drop a real event. Hold the first request on the replacement
	// transport while retiring just one reader and changing storage.
	pause.Store(true)
	relay.generation.Add(1)
	update("lost")
	g.Eventually(held, 6*time.Second).Should(gomega.BeClosed())
	g.Expect(second.Stats().SizeBytes()).To(gomega.BeZero())
	closed := make(chan struct{})
	go func() { first.Close(); close(closed) }()
	g.Eventually(closed, 2*time.Second).Should(gomega.BeClosed())
	g.Expect(first.Closed()).To(gomega.BeTrue())
	g.Expect(second.Closed()).To(gomega.BeFalse())
	update("gap")
	close(resume)
	marker := coherence.NewMapListener[string, any]()
	g.Expect(cache.AddKeyListener(ctx, marker, "barrier")).To(gomega.Succeed())
	g.Expect(cache.RemoveKeyListener(ctx, marker, "barrier")).To(gomega.Succeed())
	read(second, "a", "gap")
	if raw != nil {
		frame, err := raw.Get(ctx, "a")
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(frame.Bytes()).To(gomega.Equal([]byte("\x15\x4e\x03gap")))
	}
	update("restored")
	g.Eventually(events, 5*time.Second).Should(gomega.Receive(gomega.Equal("a")))
	read(second, "a", "restored")
	if raw != nil {
		g.Expect(raw.Stats().Size()).To(gomega.BeZero())
		raw.Close()
	}
	g.Expect(writer.Truncate(ctx)).To(gomega.Succeed())
	g.Eventually(truncated, 5*time.Second).Should(gomega.Receive())
	g.Expect(second.Stats().Size()).To(gomega.BeZero())
	read(second, "a", "missing")
	update("before destroy")
	read(second, "a", "before destroy")
	g.Expect(writer.Destroy(ctx)).To(gomega.Succeed())
	g.Eventually(destroyed, 5*time.Second).Should(gomega.Receive())
	g.Expect(second.Closed()).To(gomega.BeTrue())
	g.Expect(second.Stats().Size()).To(gomega.BeZero())

	replacement, err := coherence.GetNamedCache[string, int32](session, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	fresh, err := coherence.NewNearReader(ctx, replacement)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	_, err = replacement.Put(ctx, "a", 12)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	view, err := coherence.NewContinuousQueryCache(ctx, replacement, aboveTen())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer view.Close()
	temporary, err := coherence.NewNearReader(ctx, replacement)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	temporary.Close()
	second.Close()
	awaitView(t, view, map[string]int32{"a": 12})
	g.Expect(fresh.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(12))))
	view.Close()
	replacement.Release()
	g.Expect(fresh.Closed()).To(gomega.BeTrue())
	g.Expect(fresh.Stats().SizeBytes()).To(gomega.BeZero())
}

func liveReaderFill(t *testing.T, address string) {
	ctx, barrier, _, m, peer := nearSessions[int32](t, address, "pof", "map", "pof", coherence.ListenAllInvalidate)
	g := gomega.NewWithT(t)
	updates := make(chan struct{}, 1)
	g.Expect(m.AddListenerLite(ctx, coherence.NewMapListener[string, int32]().OnAny(func(coherence.MapEvent[string, int32]) { updates <- struct{}{} }))).To(gomega.Succeed())
	_, err := peer.Put(ctx, "a", 1)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Eventually(updates, 5*time.Second).Should(gomega.Receive())
	reader, err := coherence.NewNearReader(ctx, m)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer reader.Close()
	held := make(chan func() error, 1)
	barrier.next <- held
	old := make(chan int32, 1)
	go func() {
		v, err := reader.Get(ctx, "a")
		if err != nil || v == nil {
			old <- -1
			return
		}
		old <- *v
	}()
	var release func() error
	g.Eventually(held, 5*time.Second).Should(gomega.Receive(&release))
	_, err = peer.Put(ctx, "a", 2)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Eventually(updates, 5*time.Second).Should(gomega.Receive())
	g.Expect(reader.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(2))))
	g.Expect(release()).To(gomega.Succeed())
	g.Eventually(old, 5*time.Second).Should(gomega.Receive(gomega.Equal(int32(1))))
	g.Expect(reader.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(2))))
	g.Expect(reader.Stats().GetCacheHits()).To(gomega.Equal(int64(1)))
	g.Expect(m.GetNearCacheStats().Size()).To(gomega.BeZero())
}

// An encoded reader does not require the source to understand the value's
// portable type. A failed typed decode cannot evict or populate its sibling.
func liveOpaqueReader(t *testing.T, ctx context.Context, s, peer *coherence.Session) {
	t.Helper()
	g := gomega.NewWithT(t)
	name := "pof-opaque-" + uuid.NewString()
	writer, err := coherence.GetNamedMap[string, pof.RawValue](peer, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	unknown, err := pof.NewRawValue([]byte{0x15, 0x93, 0x9c, 1, 0, 0x40})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	want := map[string]pof.RawValue{"a": unknown, "b": rawFixture(t, "null")}
	g.Expect(writer.PutAll(ctx, want)).To(gomega.Succeed())
	source, err := coherence.GetNamedCache[string, any](s, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	raw, err := coherence.NewEncodedNearReader(ctx, source, coherence.NearCacheOptions{
		HighUnitsMemory: 16, InvalidationStrategy: coherence.ListenAllInvalidate,
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	typed, err := coherence.NewNearReader(ctx, source)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	rows, err := raw.GetAll(ctx, []string{"a", "b", "c"})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(rows).To(gomega.HaveLen(2))
	for _, row := range rows {
		g.Expect(row.Value.Bytes()).To(gomega.Equal(want[row.Key].Bytes()))
		row.Value.Bytes()[0] = 0
	}
	_, err = typed.Get(ctx, "a")
	g.Expect(err).To(gomega.HaveOccurred())
	g.Expect(typed.Stats().Size()).To(gomega.BeZero())
	typed.Close()
	for k, v := range want {
		f, err := raw.Get(ctx, k)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(f.Bytes()).To(gomega.Equal(v.Bytes()))
	}
	g.Expect(raw.Stats().SizeBytes()).To(gomega.BeEquivalentTo(16))
	g.Expect(raw.Stats().GetCacheHits()).To(gomega.Equal(int64(2)))
	raw.Close()
	source.Release()
	g.Expect(writer.Destroy(ctx)).To(gomega.Succeed())
}
