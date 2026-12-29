/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

type predicateCase struct {
	name          string
	filter        filters.Filter
	match, change any
	remains       bool
	key, excluded any
}

type nullableAccount struct{ Owner *string }

func viewCases(format, store string) []predicateCase {
	id := extractors.Identity[string]()
	tags := id
	values := func(items ...string) any {
		list := make([]any, len(items))
		for i, s := range items {
			list[i] = s
		}
		if format == "json" {
			return map[string]any{"tags": list}
		}
		return list
	}
	if format == "json" {
		tags = extractors.Extract[string]("tags")
	}
	cases := []predicateCase{
		{"like-escape", filters.LikeWithEscape(id, "a!_%", '!', true), "A_0", "Abc", false, "k", nil},
		{"like-default", filters.Like(id, "0%", false), "0x", "%", false, "k", nil},
		{"like-zero", filters.LikeWithEscape(id, "0%", '0', false), "%", "0x", false, "k", nil},
		{"regex", filters.Regex(id, "A.*"), "Abc", "abc", false, "k", nil},
		{"present-null", filters.Present(), nil, "changed", true, "k", nil},
		{"key", filters.Equal(extractors.Key[string](), "k"), "first", "second", true, "k", "other"},
		{"contains", filters.Contains(tags, "b"), values("a", "b"), values("a"), false, "k", nil},
		{"contains-all", filters.ContainsAll(tags, "a", "b"), values("a", "b"), values("b"), false, "k", nil},
		{"contains-any", filters.ContainsAny(tags, "a", "b"), values("b"), values("c"), false, "k", nil},
	}
	if format == "json" {
		label := filters.Like(extractors.Extract[string]("label"), "A%", false)
		ada := map[string]any{"label": "Ada"}
		cases = append(cases,
			predicateCase{"null-label", label, ada, map[string]any{"label": nil}, false, "k", nil},
			predicateCase{"absent-label", label, ada, map[string]any{"other": "Ada"}, false, "k", nil})
	} else if store == "pof" {
		key, other := compositeKey{"west", 1<<53 + 1}, compositeKey{"east", 1 << 53}
		ada := "Ada"
		cases = append(cases,
			predicateCase{"tenant", filters.Equal(extractors.Key(extractors.Extract[string]("tenant")), key.Tenant), "first", "second", true, key, other},
			predicateCase{"key-path", filters.Equal(extractors.Pof[int64](1).FromKey(), key.ID), "first", "second", true, key, other},
			predicateCase{"value-path", filters.Equal(extractors.Pof[string](0), "Ada"), nullableAccount{&ada}, nullableAccount{}, false, "k", nil})
	}
	return cases
}

func TestLiveViewPredicates(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"pof", "java"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				for _, tc := range viewCases(format, store) {
					t.Run(tc.name, func(t *testing.T) {
						t.Parallel()
						tc.exercise(t, address, format, store)
					})
				}
			})
		}
	}
}

func (tc predicateCase) exercise(t *testing.T, address, format, store string) {
	g := gomega.NewWithT(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	local, relay := startGapRelay(t, address, nil)
	options := []func(*coherence.SessionOptions){coherence.WithPlainText(), coherence.WithFormat(format)}
	if format == "pof" {
		reg := &pof.Registry{}
		g.Expect(pof.Register(reg, 10001, 0, writeComposite, readComposite)).To(gomega.Succeed())
		g.Expect(pof.Register(reg, 10002, 2, func(w *pof.Writer, a nullableAccount) {
			w.Write(0, a.Owner)
			w.Write(1, int64(42))
			w.Write(2, "EUR")
		}, func(r *pof.Reader) nullableAccount {
			if owner, ok := pof.ReadOptional[string](r, 0); ok {
				return nullableAccount{&owner}
			}
			return nullableAccount{}
		})).To(gomega.Succeed())
		options = append(options, coherence.WithPOFRegistry(reg))
	}
	name := store + "-pred-" + uuid.NewString()
	open := func(addr string) coherence.NamedCache[any, any] {
		s, err := coherence.NewSession(ctx, append(options, coherence.WithAddress(addr))...)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		t.Cleanup(s.Close)
		checkNegotiated(t, s, format)
		cache, err := coherence.GetNamedCache[any, any](s, name)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		return cache
	}
	reader, peer := open(local), open(address)
	put := func(k, v any) {
		t.Helper()
		_, err := peer.Put(ctx, k, v)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	if tc.excluded != nil {
		put(tc.excluded, tc.match)
	}
	put(tc.key, tc.match)
	relay.sourceReady.Store(true)
	view, err := coherence.NewContinuousQueryCache(ctx, reader, tc.filter)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer view.Close()

	check := func(present bool, value any, reloads uint64) {
		t.Helper()
		want := map[any]any{}
		if present {
			want[tc.key] = value
		}
		var got map[any]any
		var readErr error
		g.Eventually(func() bool {
			got, readErr = view.Snapshot()
			status := view.Status()
			return readErr == nil && status.PendingKeys == 0 && status.ResyncCount == reloads && reflect.DeepEqual(got, want)
		}, 8*time.Second, 10*time.Millisecond).Should(gomega.BeTrue(), func() string {
			return fmt.Sprintf("snapshot %v error %v status %+v, want %v after %d resyncs", got, readErr, view.Status(), want, reloads)
		})
		fresh := map[any]any{}
		for row := range peer.EntrySetFilter(ctx, tc.filter) {
			g.Expect(row.Err).NotTo(gomega.HaveOccurred())
			fresh[row.Key] = row.Value
		}
		g.Expect(fresh).To(gomega.Equal(want))
	}
	remove := func() {
		_, err := peer.Remove(ctx, tc.key)
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	check(true, tc.match, 0)
	put(tc.key, tc.change)
	check(tc.remains, tc.change, 0)
	put(tc.key, tc.match)
	check(true, tc.match, 0)
	remove()
	check(false, nil, 0)
	_, err = peer.PutWithExpiry(ctx, tc.key, tc.match, time.Second)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	check(true, tc.match, 0)
	check(false, nil, 0)
	g.Expect(peer.ContainsKey(ctx, tc.key)).To(gomega.BeFalse())

	// Drop the matching insert before dispatch. Only a rescan can restore
	// it, and the final delete needs a working replacement subscription.
	relay.interrupt.Store(true)
	put(tc.key, tc.match)
	check(true, tc.match, 1)
	remove()
	check(false, nil, 1)
}
