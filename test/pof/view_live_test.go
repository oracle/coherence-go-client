/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"iter"
	"maps"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func awaitView(t *testing.T, view *coherence.ContinuousQueryCache[string, int32], want map[string]int32) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		got, err := view.Snapshot()
		if err == nil && maps.Equal(got, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("got %v want %v: %v (%+v)", got, want, err, view.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestLiveCQC(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("set GO_POF_TEST_ADDRESS to the isolated conversion fixture")
	}
	for _, format := range []string{"json", "pof"} {
		for _, storage := range []string{"pof", "java"} {
			t.Run(format+"/"+storage, func(t *testing.T) {
				t.Run("projected", func(t *testing.T) { liveProjectedView(t, address, format, storage) })
				t.Run("keySet", func(t *testing.T) { liveKeyView(t, address, format, storage) })
				ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
				defer cancel()
				open := func() *coherence.Session {
					s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(s.Close)
					checkNegotiated(t, s, format)
					return s
				}
				s, peer := open(), open()
				name := storage + "-cqc-" + uuid.NewString()
				cache, err := coherence.GetNamedCache[string, int32](s, name)
				if err != nil {
					t.Fatal(err)
				}
				writer, err := coherence.GetNamedMap[string, int32](peer, name)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := writer.Destroy(ctx); err != nil {
						t.Error(err)
					}
				}()
				seed := map[string]int32{"a": 12, "out": 2, "<zero>🥁": 0}
				if err := writer.PutAll(ctx, seed); err != nil {
					t.Fatal(err)
				}
				start, stop := context.WithCancel(ctx)
				view, err := coherence.NewContinuousQueryCache(start, cache, aboveTen())
				stop()
				if err != nil {
					t.Fatal(err)
				}
				defer view.Close()
				awaitView(t, view, map[string]int32{"a": 12})
				rows, err := view.Select(func(_ string, v *int32) bool { return v != nil && *v > 11 })
				if err != nil || len(rows) != 1 || rows[0].Key != "a" || *rows[0].Value != 12 {
					t.Fatal(rows, err)
				}
				*rows[0].Value = 0
				awaitView(t, view, map[string]int32{"a": 12})
				all, err := coherence.NewContinuousQueryCache(ctx, cache, filters.Always())
				if err != nil {
					t.Fatal(err)
				}
				defer all.Close()
				awaitView(t, all, seed)
				if v, ok, err := all.Get("<zero>🥁"); v != 0 || !ok || err != nil {
					t.Fatalf("zero %d %v %v", v, ok, err)
				}
				if ok, err := view.ContainsKey("out"); ok || err != nil {
					t.Fatal(ok, err)
				}
				for _, n := range []int32{13, 1, 3, 17, 16} {
					if _, err := writer.Put(ctx, "a", n); err != nil {
						t.Fatal(err)
					}
					want := map[string]int32{}
					if n > 10 {
						want["a"] = n
					}
					awaitView(t, view, want)
					seed["a"] = n
					awaitView(t, all, seed)
				}
				if _, err := writer.Remove(ctx, "a"); err != nil {
					t.Fatal(err)
				}
				awaitView(t, view, map[string]int32{})
				view.Close()
				if _, err := view.Size(); !errors.Is(err, coherence.ErrViewClosed) {
					t.Fatal(err)
				}
				delete(seed, "a")
				if _, err := writer.Put(ctx, "out", 22); err != nil {
					t.Fatal(err)
				}
				seed["out"] = 22
				awaitView(t, all, seed)
				want := map[string]int32{}
				for row := range cache.EntrySetFilter(ctx, filters.Always()) {
					if row.Err != nil {
						t.Fatal(row.Err)
					}
					want[row.Key] = row.Value
				}
				if !maps.Equal(want, seed) {
					t.Fatalf("independent query: %v", want)
				}
			})
		}
	}
}

func liveKeyView(t *testing.T, address, format, storage string) {
	g := gomega.NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	local, relay := startGapRelay(t, address, nil)
	open := func(addr string) *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		checkNegotiated(t, s, format)
		t.Cleanup(s.Close)
		return s
	}
	name := storage + "-key-view-" + uuid.NewString()
	reader, peer := open(local), open(address)
	// This binding deliberately cannot read the integers sent by the peer.
	m, err := coherence.GetNamedMap[string, string](reader, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	w, err := coherence.GetNamedCache[string, any](peer, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { g.Expect(w.Destroy(ctx)).To(gomega.Succeed()) }()
	put := func(value int32) {
		t.Helper()
		_, err := w.Put(ctx, "a", value)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	put(12)
	relay.sourceReady.Store(true)
	set, err := coherence.NewContinuousKeySet(ctx, m, aboveTen(), coherence.WithViewCapacity(1, 4))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer set.Close()
	expect := func(n int) {
		t.Helper()
		g.Eventually(set.Size, 6*time.Second).Should(gomega.Equal(n))
		g.Expect(set.ContainsKey("a")).To(gomega.Equal(n == 1))
		g.Expect(set.Status().Bytes).To(gomega.Equal(4 * n))
	}
	expect(1)
	changes, stop := iter.Pull2(set.Changes(ctx, 12, 1024))
	defer stop()
	keyEvent := func(kind coherence.ViewChangeKind) {
		t.Helper()
		e, err, ok := changes()
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(ok).To(gomega.BeTrue())
		g.Expect(e.Kind).To(gomega.Equal(kind))
		if kind == coherence.ViewDelete || kind == coherence.ViewInsert {
			g.Expect(e.Key).To(gomega.Equal("a"))
			g.Expect(e.OldValue).To(gomega.BeNil())
			g.Expect(e.NewValue).To(gomega.BeNil())
		}
	}
	keyEvent(coherence.ViewInsert)
	keyEvent(coherence.ViewSynchronized)
	g.Expect(set.Select(func(key string) bool { return key == "a" })).To(gomega.Equal([]string{"a"}))
	g.Expect(set.Select(func(key string) bool { return key == "b" })).To(gomega.BeEmpty())
	keys, err := set.Snapshot()
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(keys).To(gomega.Equal([]string{"a"}))
	keys[0] = "changed"
	put(0)
	expect(0)
	keyEvent(coherence.ViewDelete)
	put(23)
	expect(1)
	keyEvent(coherence.ViewInsert)
	relay.interrupt.Store(true)
	put(0)
	expect(0)
	keyEvent(coherence.ViewReset)
	keyEvent(coherence.ViewSynchronized)
	g.Expect(set.Status().ResyncCount).To(gomega.Equal(uint64(1)))
	_, err = w.PutWithExpiry(ctx, "a", int32(30), time.Second)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	expect(1)
	keyEvent(coherence.ViewInsert)
	expect(0)
	keyEvent(coherence.ViewDelete)
	stop()
	set.Close()
	g.Expect(set.WaitReady(ctx)).To(gomega.MatchError(coherence.ErrViewClosed))
	_, err = w.Put(ctx, "null", nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	all, err := coherence.NewContinuousKeySet(ctx, m, filters.Always())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer all.Close()
	g.Expect(all.ContainsKey("null")).To(gomega.BeTrue())
	g.Expect(m.ContainsKey(ctx, "null")).To(gomega.BeTrue())
}

func liveProjectedView(t *testing.T, address, format, storage string) {
	g := gomega.NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	local, relay := startGapRelay(t, address, nil)
	open := func(addr string) *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat(format))
		g.Expect(err).NotTo(gomega.HaveOccurred())
		checkNegotiated(t, s, format)
		t.Cleanup(s.Close)
		return s
	}
	name := storage + "-projected-" + uuid.NewString()
	m, err := coherence.GetNamedMap[string, int32](open(local), name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	peer, err := coherence.GetNamedMap[string, int32](open(address), name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { g.Expect(peer.Destroy(ctx)).To(gomega.Succeed()) }()
	put := func(x int32) {
		t.Helper()
		_, err := peer.Put(ctx, "a", x)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	put(11)
	relay.sourceReady.Store(true)
	const base int64 = 1 << 53
	view, err := coherence.NewProjectedQueryCache(ctx, m, aboveTen(), func(_ context.Context, x *int32) (*int64, error) {
		if x == nil || *x == 30 {
			return nil, nil
		}
		n := base + int64(*x)
		return &n, nil
	}, coherence.WithViewCapacity(1, 32))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer view.Close()
	rows, err := view.Snapshot()
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(rows).To(gomega.HaveLen(1))
	g.Expect(rows[0].Key).To(gomega.Equal("a"))
	g.Expect(rows[0].Value).To(gomega.HaveValue(gomega.Equal(base + 11)))
	*rows[0].Value = 0
	expect := func(n int64) {
		t.Helper()
		g.Eventually(func() bool {
			x, ok, err := view.Get("a")
			return err == nil && ok && x != nil && *x == base+n
		}, 6*time.Second).Should(gomega.BeTrue())
	}
	index, err := view.Index(32)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer index.Close()
	matches := func(n int64) {
		t.Helper()
		result := base + n
		g.Expect(index.Keys(&result)).To(gomega.Equal([]string{"a"}))
		g.Expect(coherence.RangeKeys(index, &result, &result, true, true)).To(gomega.Equal([]string{"a"}))
		g.Expect(coherence.RangeKeys(index, &result, nil, false, true)).To(gomega.BeEmpty())
		g.Expect(view.Select(func(k string, v *int64) bool { return k == "a" && v != nil && *v == result })).To(gomega.HaveLen(1))
	}
	expect(11)
	matches(11)
	changes, stop := iter.Pull2(view.Changes(ctx, 16, 2048))
	defer stop()
	read := func(kind coherence.ViewChangeKind) coherence.ViewChange[string, int64] {
		t.Helper()
		e, err, ok := changes()
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(ok).To(gomega.BeTrue())
		g.Expect(e.Kind).To(gomega.Equal(kind))
		return e
	}
	g.Expect(read(coherence.ViewInsert).NewValue).To(gomega.HaveValue(gomega.Equal(base + 11)))
	read(coherence.ViewSynchronized)
	put(13)
	expect(13)
	matches(13)
	old := base + 11
	g.Expect(index.Keys(&old)).To(gomega.BeEmpty())
	update := read(coherence.ViewUpdate)
	g.Expect(update.OldValue).To(gomega.HaveValue(gomega.Equal(base + 11)))
	g.Expect(update.NewValue).To(gomega.HaveValue(gomega.Equal(base + 13)))
	put(30)
	g.Eventually(func() bool {
		x, ok, err := view.Get("a")
		return err == nil && ok && x == nil
	}, 6*time.Second).Should(gomega.BeTrue())
	g.Expect(view.ContainsKey("a")).To(gomega.BeTrue())
	g.Expect(index.Keys(nil)).To(gomega.Equal([]string{"a"}))
	g.Expect(coherence.RangeKeys(index, nil, nil, false, false)).To(gomega.BeEmpty())
	g.Expect(view.Select(func(_ string, v *int64) bool { return v == nil })).To(gomega.HaveLen(1))
	g.Expect(read(coherence.ViewUpdate).NewValue).To(gomega.BeNil())
	put(0)
	g.Eventually(view.Size, 6*time.Second).Should(gomega.Equal(0))
	g.Expect(index.Keys(nil)).To(gomega.BeEmpty())
	g.Expect(read(coherence.ViewDelete).OldValue).To(gomega.BeNil())
	put(17)
	expect(17)
	read(coherence.ViewInsert)
	relay.interrupt.Store(true)
	put(19)
	expect(19)
	_, err = index.Keys(nil)
	g.Expect(errors.Is(err, coherence.ErrViewUnavailable)).To(gomega.BeTrue())
	_, err = coherence.RangeKeys(index, nil, nil, false, false)
	g.Expect(errors.Is(err, coherence.ErrViewUnavailable)).To(gomega.BeTrue())
	replacement, err := view.Index(32)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer replacement.Close()
	latest := base + 19
	g.Expect(replacement.Keys(&latest)).To(gomega.Equal([]string{"a"}))
	g.Expect(coherence.RangeKeys(replacement, &latest, nil, true, false)).To(gomega.Equal([]string{"a"}))
	replacement.Close()
	expect(19)
	reset := read(coherence.ViewReset)
	insert := read(coherence.ViewInsert)
	g.Expect(insert.Generation).To(gomega.BeNumerically(">", reset.Generation))
	g.Expect(insert.NewValue).To(gomega.HaveValue(gomega.Equal(base + 19)))
	read(coherence.ViewSynchronized)
	stop()
	g.Expect(view.Status().ResyncCount).To(gomega.Equal(uint64(1)))
	view.Close()
	g.Expect(view.WaitReady(ctx)).To(gomega.MatchError(coherence.ErrViewClosed))
	g.Expect(m.Get(ctx, "a")).To(gomega.HaveValue(gomega.Equal(int32(19))))
}
