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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLivePathControls(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	reg := accountRegistry(t, 2)
	if err := pof.Register(reg, 10001, 0, writeComposite, readComposite); err != nil {
		t.Fatal(err)
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"pof", "java"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				g := gomega.NewWithT(t)
				opts := []func(*coherence.SessionOptions){coherence.WithAddress(address), coherence.WithPlainText()}
				if format == "pof" {
					opts = append(opts, coherence.WithFormat(format), coherence.WithPOFRegistry(reg))
				}
				s, err := coherence.NewSession(ctx, opts...)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer s.Close()
				checkNegotiated(t, s, format)
				name := store + "-paths-" + uuid.NewString()
				m, err := coherence.GetNamedMap[string, string](s, name)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer m.Release()
				g.Expect(m.PutAll(ctx, map[string]string{"one": "two", "two": "one"})).To(gomega.Succeed())
				key := extractors.Key[string]()
				g.Expect(coherence.Invoke[string, string, string](ctx, m, "one", processors.ExtractWith(key))).To(gomega.HaveValue(gomega.Equal("one")))
				length := extractors.Key(extractors.Extract[int32]("length()"))
				g.Expect(coherence.Invoke[string, string, int32](ctx, m, "one", processors.ExtractWith(length))).To(gomega.HaveValue(gomega.Equal(int32(3))))
				var keys []string
				for row := range m.KeySetFilter(ctx, filters.Equal(key, "one")) {
					g.Expect(row.Err).NotTo(gomega.HaveOccurred())
					keys = append(keys, row.Key)
				}
				g.Expect(keys).To(gomega.Equal([]string{"one"}))
				if format == "json" {
					for _, op := range []processors.Processor{processors.ExtractWith(extractors.Pof[string](0)), processors.NewPofUpdater(0).Update(nil)} {
						_, err = coherence.Invoke[string, string, any](ctx, m, "one", op)
						g.Expect(err).To(gomega.MatchError(pof.ErrUnsupported))
					}
					return
				}
				checkBinaryPaths(t, ctx, s, store)
			})
		}
	}
}

func checkBinaryPaths(t *testing.T, ctx context.Context, s *coherence.Session, store string) {
	g := gomega.NewWithT(t)
	name := store + "-binary-" + uuid.NewString()
	m, err := coherence.GetNamedMap[any, any](s, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer m.Release()
	currency := "EUR"
	ada := account{Owner: "Ada", Balance: 42, Currency: &currency}
	balance := extractors.Pof[int64](1)
	update := processors.NewPofUpdater(1).Update(int64(43))
	if store == "java" {
		g.Expect(m.PutAll(ctx, map[any]any{"a": ada})).To(gomega.Succeed())
		for _, op := range []processors.Processor{processors.ExtractWith(balance), update} {
			_, err = coherence.Invoke[any, any, any](ctx, m, "a", op)
			g.Expect(err).To(gomega.HaveOccurred())
			if s.GetProtocolVersion() == 0 {
				g.Expect(status.Code(err)).To(gomega.Equal(codes.Internal))
			}
			got, err := m.Get(ctx, "a")
			g.Expect(err).NotTo(gomega.HaveOccurred())
			a := (*got).(account)
			g.Expect(validAccount(&a, 42)).To(gomega.BeTrue())
		}
		g.Expect(coherence.Invoke[any, any, int64](ctx, m, "a", processors.Extractor[int64]("balance"))).To(gomega.HaveValue(gomega.Equal(int64(42))))
		return
	}
	key := compositeKey{"west", 9007199254740993}
	other := compositeKey{"east", 7}
	g.Expect(m.PutAll(ctx, map[any]any{key: ada, other: account{Owner: "Ben", Balance: 13}})).To(gomega.Succeed())
	invoke := func(k any, op processors.Processor) any {
		t.Helper()
		r, err := coherence.Invoke[any, any, any](ctx, m, k, op)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		if r == nil {
			return nil
		}
		return *r
	}
	keys := func(f filters.Filter) []any {
		t.Helper()
		var result []any
		for row := range m.KeySetFilter(ctx, f) {
			g.Expect(row.Err).NotTo(gomega.HaveOccurred())
			result = append(result, row.Key)
		}
		return result
	}
	id := balance.FromKey()
	owner := extractors.Pof[string](0)
	tenant := extractors.Key(extractors.Extract[string]("tenant"))
	g.Expect(invoke(key, processors.ExtractWith(tenant))).To(gomega.Equal("west"))
	length := extractors.Chain[int32](owner, extractors.Extract[int32]("length()"))
	g.Expect(invoke(key, processors.ExtractWith(length))).To(gomega.Equal(int32(3)))
	g.Expect(invoke(key, processors.ExtractWith(extractors.MultiOf(id, owner, balance)))).To(gomega.Equal([]any{key.ID, "Ada", int64(42)}))
	g.Expect(keys(filters.Equal(id, key.ID))).To(gomega.Equal([]any{key}))
	g.Expect(coherence.AddIndex(ctx, m, balance, true)).To(gomega.Succeed())
	rich := filters.Greater(balance, 41)
	g.Expect(keys(rich)).To(gomega.Equal([]any{key}))
	g.Expect(coherence.AggregateFilter(ctx, m, rich, aggregators.Max(balance))).To(gomega.HaveValue(gomega.Equal(int64(42))))
	g.Expect(invoke(key, update)).To(gomega.BeTrue())
	g.Expect(coherence.AggregateFilter(ctx, m, rich, aggregators.Max(balance))).To(gomega.HaveValue(gomega.Equal(int64(43))))
	g.Expect(coherence.RemoveIndex(ctx, m, balance)).To(gomega.Succeed())

	raw, err := coherence.GetNamedCache[any, pof.RawValue](s, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer raw.Release()
	g.Expect(raw.Get(ctx, key)).To(gomega.HaveValue(gomega.Equal(rawFixture(t, "account-v2-after-v1-edit"))))
	if os.Getenv("GO_POF_TEST_PEER") == "1" {
		// The Java storage member reads the same composite key and checks
		// the entire Account, including the retained v2 currency.
		fmt.Println("PEER exchange", name, "composite 43 get")
		var frame, partition, decoration string
		_, err = fmt.Fscanln(os.Stdin, &frame, &partition, &decoration)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(frame).To(gomega.Equal("15919c0100004e04776573740142818080808080802040"))
	}
	g.Expect(invoke("missing", processors.ExtractWith(balance))).To(gomega.BeNil())
	g.Expect(invoke(other, processors.ExtractWith(extractors.Pof[any](7)))).To(gomega.BeNil())
	g.Expect(invoke(other, processors.ExtractWith(extractors.Pof[int32](7)))).To(gomega.Equal(int32(0)))
	g.Expect(invoke(other, processors.NewPofUpdater(0).Update(nil))).To(gomega.BeTrue())
	g.Expect(invoke(other, processors.ExtractWith(owner))).To(gomega.BeNil())
	g.Expect(invoke(other, processors.ExtractWith(extractors.Pof[any](0)))).To(gomega.BeNil())

	checkNestedPath(t, ctx, s, ada)
}

func checkNestedPath(t *testing.T, ctx context.Context, s *coherence.Session, ada account) {
	g := gomega.NewWithT(t)
	name := "pof-nested-" + uuid.NewString()
	m, err := coherence.GetNamedMap[string, any](s, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer m.Release()
	invoke := func(op processors.Processor) any {
		t.Helper()
		r, err := coherence.Invoke[string, any, any](ctx, m, "list", op)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(r).NotTo(gomega.BeNil())
		return *r
	}
	// Seed before subscribing so the old insert cannot evict the warm row.
	small := ada
	small.Balance = 1
	g.Expect(m.PutAll(ctx, map[string]any{"list": []any{small, ada}})).To(gomega.Succeed())
	front, err := coherence.GetNamedCache[string, pof.RawValue](s, name, coherence.WithNearCache(&coherence.NearCacheOptions{
		InvalidationStrategy: coherence.ListenAllInvalidate, HighUnits: 4,
	}))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer front.Release()
	g.Expect(invoke(processors.ExtractWith(extractors.Pof[any](0, 1)))).To(gomega.Equal(int32(1)))
	g.Expect(invoke(processors.ExtractWith(extractors.Pof[int32](0, 1)))).To(gomega.Equal(int32(1)))
	g.Expect(invoke(processors.ExtractWith(extractors.Pof[int64](0, 1)))).To(gomega.Equal(int64(1)))
	before, err := front.Get(ctx, "list")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(front.GetNearCacheStats().Size()).To(gomega.BeNumerically("==", 1))
	g.Expect(invoke(processors.NewPofUpdater(0, 1).Update(int64(43)))).To(gomega.BeTrue())
	g.Expect(front.GetNearCacheStats().Size()).To(gomega.BeZero())
	after, err := front.Get(ctx, "list")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(after.Bytes()).NotTo(gomega.Equal(before.Bytes()))
	list, err := m.Get(ctx, "list")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	items := (*list).([]any)
	g.Expect(items).To(gomega.HaveLen(2))
	for i, want := range []int64{43, 42} {
		a := items[i].(account)
		g.Expect(validAccount(&a, want)).To(gomega.BeTrue())
	}
}
