/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveQueryParity(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	p := accountSession(t, ctx, address, 2)
	j, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText())
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	checkNegotiated(t, j, "json")
	for _, store := range []string{"pof", "java"} {
		for _, format := range []string{"pof", "json"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				session := p
				if format == "json" {
					session = j
				}
				m, err := coherence.GetNamedMap[string, any](session, store+"-order-"+uuid.NewString())
				if err != nil {
					t.Fatal(err)
				}
				defer m.Release()
				t.Run("bounds", func(t *testing.T) { liveBounds(t, ctx, m) })
				t.Run("stream", func(t *testing.T) { liveStreams(t, ctx, m, format) })
				t.Run("pages", func(t *testing.T) { livePages(t, ctx, m) })
				t.Run("filteredPages", func(t *testing.T) { liveFilteredPages(t, ctx, m) })
				t.Run("sort", func(t *testing.T) {
					fixed := os.Getenv("GO_POF_TEST_SORTED") == "1"
					ordered := fixed || store != "pof" || session.GetProtocolVersion() == 0
					liveSort(t, ctx, m, format, fixed, ordered)
				})
			})
		}
	}
}

type parityMap = coherence.NamedMap[string, any]

func replaceRows(t *testing.T, ctx context.Context, m parityMap, rows map[string]any) {
	t.Helper()
	if err := m.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.PutAll(ctx, rows); err != nil {
		t.Fatal(err)
	}
}

func liveBounds(t *testing.T, ctx context.Context, m parityMap) {
	replaceRows(t, ctx, m, map[string]any{"a": int32(1), "b": int32(2), "c": int32(3)})
	id := extractors.Identity[int32]()
	keys := func(f filters.Filter, want string) {
		t.Helper()
		var got []string
		for k, err := range coherence.StreamKeys(ctx, m, f) {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, k)
		}
		slices.Sort(got)
		if fmt.Sprint(got) != want {
			t.Fatalf("keys %v, want %s", got, want)
		}
	}
	keys(filters.Between(id, 1, 3), "[a b c]")
	keys(filters.BetweenExclusive(id, 1, 3), "[b]")
	for _, c := range []struct {
		lower, upper bool
		want, equal  string
	}{
		{true, true, "[a b c]", "[b]"}, {true, false, "[a b]", "[]"}, {false, true, "[b c]", "[]"}, {false, false, "[b]", "[]"},
	} {
		keys(filters.BetweenWithBounds(id, 1, 3, c.lower, c.upper), c.want)
		keys(filters.BetweenWithBounds(id, 2, 2, c.lower, c.upper), c.equal)
	}
}

func liveStreams(t *testing.T, ctx context.Context, m parityMap, format string) {
	g := gomega.NewWithT(t)
	var zero any = int32(0)
	if format == "json" {
		zero = float64(0)
	}
	data := map[string]any{"a": zero, "b": zero, "c": nil, "d": nil, "e": false, "f": ""}
	replaceRows(t, ctx, m, data)
	entries := map[string]any{}
	for row, err := range coherence.StreamEntries(ctx, m, nil) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(entries).NotTo(gomega.HaveKey(row.Key))
		entries[row.Key] = deref(row.Value)
	}
	g.Expect(entries).To(gomega.Equal(data))
	var values []any
	for v, err := range coherence.StreamValues(ctx, m, nil) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		values = append(values, deref(v))
	}
	g.Expect(values).To(gomega.ConsistOf(zero, zero, nil, nil, false, ""))
	data = map[string]any{}
	for i := range 180 {
		data[strconv.Itoa(i)] = strconv.Itoa(i)
	}
	replaceRows(t, ctx, m, data)
	child, cancel := context.WithCancel(ctx)
	defer cancel()
	n := 0
	for _, err := range coherence.StreamValues(child, m, nil) {
		if n == 0 {
			g.Expect(err).NotTo(gomega.HaveOccurred())
			cancel()
		} else if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation: %v", err)
		}
		n++
	}
	g.Expect(n).To(gomega.Equal(2))
	n = 0
	for k, err := range coherence.StreamKeys(ctx, m, nil) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(data).To(gomega.HaveKey(k))
		n++
		if n == 2 {
			break
		}
	}
	g.Expect(n).To(gomega.Equal(2))
	for row, err := range coherence.StreamEntries(ctx, m, nil) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(data).To(gomega.HaveKeyWithValue(row.Key, deref(row.Value)))
		delete(data, row.Key)
	}
	g.Expect(data).To(gomega.BeEmpty())
}

// Stop before dispatch and after one row, then check an unrelated request
// and exhaust a fresh iterator on the same session.
func checkClose[T any](t *testing.T, ctx context.Context, m parityMap, seq iter.Seq2[T, error]) []T {
	t.Helper()
	for count := range 2 {
		next, stop := iter.Pull2(seq)
		if count == 1 {
			if _, err, ok := next(); err != nil || !ok {
				stop()
				t.Fatalf("expected first row: ok=%t, err=%v", ok, err)
			}
		}
		stop()
		stop()
		if _, _, ok := next(); ok {
			t.Fatal("row after stop")
		}
		if value, err := m.Get(ctx, "b"); err != nil || deref(value) != "same" {
			t.Fatalf("get after stop: %v, %v", value, err)
		}
	}
	var rows []T
	for row, err := range seq {
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	return rows
}

func requireEmptyPage[T any](t *testing.T, seq iter.Seq2[T, error]) {
	t.Helper()
	for row, err := range seq {
		t.Fatalf("empty cache yielded %v, %v", row, err)
	}
}

func livePages(t *testing.T, ctx context.Context, m parityMap) {
	g := gomega.NewWithT(t)
	g.Expect(m.Clear(ctx)).To(gomega.Succeed())
	requireEmptyPage(t, coherence.PagedEntries(ctx, m))
	requireEmptyPage(t, coherence.PagedKeys(ctx, m))
	requireEmptyPage(t, coherence.PagedValues(ctx, m))
	data := map[string]any{"a": "same", "b": "same", "c": nil}
	g.Expect(m.PutAll(ctx, data)).To(gomega.Succeed())
	for _, paged := range []bool{false, true} {
		keys := coherence.StreamKeys(ctx, m, nil)
		entries := coherence.StreamEntries(ctx, m, nil)
		values := coherence.StreamValues(ctx, m, nil)
		if paged {
			keys = coherence.PagedKeys(ctx, m)
			entries = coherence.PagedEntries(ctx, m)
			values = coherence.PagedValues(ctx, m)
		}
		g.Expect(checkClose(t, ctx, m, keys)).To(gomega.ConsistOf("a", "b", "c"))
		rows := checkClose(t, ctx, m, entries)
		g.Expect(rows).To(gomega.HaveLen(len(data)))
		got := map[string]any{}
		for _, r := range rows {
			got[r.Key] = deref(r.Value)
		}
		g.Expect(got).To(gomega.Equal(data))
		var all []any
		for _, v := range checkClose(t, ctx, m, values) {
			all = append(all, deref(v))
		}
		g.Expect(all).To(gomega.ConsistOf("same", "same", nil))
	}
}

func deref(v *any) any {
	if v == nil {
		return nil
	}
	return *v
}

func liveSort(t *testing.T, ctx context.Context, m parityMap, format string, fixed, enforceOrder bool) {
	g := gomega.NewWithT(t)
	project := func(v any) any {
		if n, ok := v.(float64); ok {
			return int32(n)
		}
		return v
	}
	// Legacy v1 POF storage can ignore the comparator (oracle/coherence#228).
	// Require all matching rows there, and also their rank everywhere else.
	check := func(got, want []any) {
		t.Helper()
		if enforceOrder {
			g.Expect(got).To(gomega.Equal(want))
		} else {
			g.Expect(got).To(gomega.ConsistOf(want))
		}
	}
	var checkEntry func(string, any)
	ordered := func(f filters.Filter, cmp extractors.Comparator[any], want ...any) {
		t.Helper()
		var entries, values []any
		order := coherence.OrderBy(cmp)
		keys := map[string]bool{}
		for row, err := range coherence.StreamEntries(ctx, m, f, order) {
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(keys[row.Key]).To(gomega.BeFalse())
			keys[row.Key] = true
			if checkEntry != nil {
				checkEntry(row.Key, deref(row.Value))
			}
			entries = append(entries, project(deref(row.Value)))
		}
		check(entries, want)
		for v, err := range coherence.StreamValues(ctx, m, f, order) {
			g.Expect(err).NotTo(gomega.HaveOccurred())
			values = append(values, project(deref(v)))
		}
		check(values, want)
	}
	asc, desc := extractors.Safe[any](true), extractors.Inverse[any]()
	replaceRows(t, ctx, m, map[string]any{"a": int32(7), "b": int32(3), "c": int32(5), "d": int32(1)})
	id := extractors.Identity[any]()
	g.Expect(coherence.AddIndexWithComparator(ctx, m, id, asc)).To(gomega.Succeed())
	ordered(filters.Greater(extractors.Identity[int32](), 2), asc, int32(3), int32(5), int32(7))
	ordered(nil, desc, int32(7), int32(5), int32(3), int32(1))
	g.Expect(coherence.RemoveIndex(ctx, m, id)).To(gomega.Succeed())
	replaceRows(t, ctx, m, map[string]any{"a": "aa", "b": "ddd", "c": "b", "d": "cc"})
	length := extractors.By(extractors.Extract[int32]("length()"))
	ordered(nil, extractors.ChainedComparator(length, desc), "b", "cc", "aa", "ddd")
	if !fixed {
		return
	}
	replaceRows(t, ctx, m, map[string]any{"a": int32(300), "b": int32(7), "c": int32(7), "d": int32(-9), "e": nil})
	ordered(nil, asc, nil, int32(-9), int32(7), int32(7), int32(300))
	ordered(nil, extractors.Safe[any](false), int32(-9), int32(7), int32(7), int32(300), nil)
	rows := map[string]any{}
	currency := "EUR"
	for k, n := range map[string]int64{"Zoe": 42, "Ben": 300, "Ada": 42, "Cal": -9, "Max": 999} {
		if format == "pof" {
			rows[k] = account{Owner: k, Balance: n, Currency: &currency}
		} else {
			rows[k] = map[string]any{"@class": "account", "owner": k, "balance": n, "currency": currency}
		}
	}
	replaceRows(t, ctx, m, rows)
	checkEntry = func(k string, v any) {
		if a, ok := v.(account); ok {
			g.Expect(k).To(gomega.Equal(a.Owner))
		} else {
			g.Expect(k).To(gomega.Equal(v.(map[string]any)["owner"]))
		}
	}
	balance := extractors.By(extractors.Extract[int64]("balance"))
	owner := extractors.By(extractors.Extract[string]("owner"))
	f := filters.NotEqual(extractors.Extract[string]("owner"), "Max")
	project = func(v any) any {
		if a, ok := v.(account); ok {
			return a.Balance
		}
		return int64(v.(map[string]any)["balance"].(float64))
	}
	ordered(f, extractors.SafeWith(balance, true), int64(-9), int64(42), int64(42), int64(300))
	ordered(f, extractors.Inverse(balance), int64(300), int64(42), int64(42), int64(-9))
	project = func(v any) any {
		if a, ok := v.(account); ok {
			return a.Owner
		}
		return v.(map[string]any)["owner"]
	}
	ordered(f, extractors.ChainedComparator(balance, extractors.Inverse(owner)), "Cal", "Zoe", "Ada", "Ben")
}

func liveFilteredPages(t *testing.T, ctx context.Context, m parityMap) {
	g := gomega.NewWithT(t)
	replaceRows(t, ctx, m, map[string]any{"a": "same", "b": "same", "c": nil, "d": "other"})
	f := filters.Equal(extractors.Identity[string](), "same")
	pages := checkClose(t, ctx, m, coherence.StreamKeyPages(ctx, m, f, 1))
	g.Expect(pages).To(gomega.ConsistOf([]string{"a"}, []string{"b"}))
	values := checkClose(t, ctx, m, coherence.StreamValuePages(ctx, m, filters.Always(), 3))
	g.Expect(values).To(gomega.HaveLen(2))
	g.Expect(values[0]).To(gomega.HaveLen(3))
	g.Expect(values[1]).To(gomega.HaveLen(1))
	var flat []any
	for _, page := range values {
		for _, v := range page {
			flat = append(flat, deref(v))
		}
	}
	g.Expect(flat).To(gomega.ConsistOf("same", "same", nil, "other"))
	requireEmptyPage(t, coherence.StreamEntryPages(ctx, m, filters.Never(), 2))
	if os.Getenv("GO_POF_TEST_SORTED") != "1" {
		return
	}
	data := map[string]any{"zero": int32(0), "a": int32(1), "b": int32(2), "c": int32(2), "d": int32(2), "e": int32(3)}
	replaceRows(t, ctx, m, data)
	filter := filters.Greater(extractors.Identity[int32](), 0)
	order := coherence.OrderBy(extractors.Safe[int32](true))
	var sizes []int
	var ranks []string
	for page, err := range coherence.StreamEntryPages(ctx, m, filter, 2, order) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		sizes = append(sizes, len(page))
		for _, row := range page {
			v, ok := data[row.Key]
			if !ok || fmt.Sprint(v) != fmt.Sprint(deref(row.Value)) {
				t.Fatalf("unexpected entry %v", row)
			}
			ranks = append(ranks, fmt.Sprint(v))
			delete(data, row.Key)
		}
	}
	g.Expect(sizes).To(gomega.Equal([]int{2, 2, 1}))
	g.Expect(ranks).To(gomega.Equal([]string{"1", "2", "2", "2", "3"}))
	g.Expect(data).To(gomega.Equal(map[string]any{"zero": int32(0)}))
}
