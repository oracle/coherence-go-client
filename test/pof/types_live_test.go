/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"math"
	"math/big"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLivePrimitiveTypes(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	s := accountSession(t, ctx, address, 2)
	for _, store := range []string{"pof", "java"} {
		t.Run(store+"/arrays", func(t *testing.T) {
			checkArrays(t, ctx, s, store)
		})
		t.Run(store+"/big-integer", func(t *testing.T) {
			checkBigInteger(t, ctx, s, store)
		})
	}
	// Converting storage may materialize java.sql classes or normalize
	// time zones. Match complete temporal frames on POF storage.
	t.Run("pof/calendar", func(t *testing.T) {
		name := "pof-calendar-" + uuid.NewString()
		day := pof.Date{Year: 2000, Month: 2, Day: 29}
		clock := pof.Time{Hour: 3, Minute: 4, Second: 5, Nanosecond: 123456789, Zone: pof.ZoneUTC}
		stamp := pof.Timestamp{Date: day, Time: clock}
		g := gomega.NewWithT(t)
		m, err := coherence.GetNamedMap[string, any](s, name)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer m.Release()
		_, err = m.Put(ctx, "k", day)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		prev, err := m.Put(ctx, "k", stamp)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(prev).To(gomega.HaveValue(gomega.Equal(day)))
		rows := map[string]any{
			"offset": pof.Time{Hour: 4, Minute: 5, Second: 6, Nanosecond: 1, Zone: pof.ZoneOffset, OffsetHour: -3, OffsetMinute: 30},
			"clock":  clock,
			"local":  pof.Timestamp{Date: day, Time: pof.Time{Hour: 12, Minute: 34, Second: 56}},
		}
		g.Expect(m.PutAll(ctx, rows)).To(gomega.Succeed())
		rows["k"] = stamp
		checkTypeRows(t, ctx, s, m, rows)
	})
}

func checkArrays(t *testing.T, ctx context.Context, s *coherence.Session, store string) {
	t.Helper()
	g := gomega.NewWithT(t)
	name := store + "-arrays-" + uuid.NewString()
	rows := map[string]any{
		"booleans": []bool{true, false},
		"bytes":    []byte{0, 255},
		"shorts":   []int16{math.MinInt16, 0, math.MaxInt16},
		"integers": []int32{-1, 0, 1},
		"longs":    []int64{math.MinInt64, 1<<53 + 1},
		"floats":   []float32{float32(math.Copysign(0, -1)), 1.25, float32(math.Inf(1))},
		"doubles":  []float64{math.Copysign(0, -1), math.SmallestNonzeroFloat64, -2.5},
		"chars":    []uint16{'a', 'b', 0, '€', 0xd83e, 0xdd41},
		"empty":    []bool{},
	}
	m, err := coherence.GetNamedMap[string, any](s, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(m.PutAll(ctx, rows)).To(gomega.Succeed())
	checkTypeRows(t, ctx, s, m, rows)
	m.Release()

	near, err := coherence.GetNamedMap[string, []int64](s, name, coherence.WithNearCache(&coherence.NearCacheOptions{
		InvalidationStrategy: coherence.ListenAllInvalidate, HighUnits: 4,
	}))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer near.Release()
	a, err := near.Get(ctx, "longs")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(a).To(gomega.HaveValue(gomega.Equal(rows["longs"])))
	(*a)[0] = 1
	hit, err := near.Get(ctx, "longs")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(hit).To(gomega.HaveValue(gomega.Equal(rows["longs"])))
	g.Expect(near.GetNearCacheStats().GetCacheHits()).To(gomega.BeNumerically("==", 1))
}

func checkTypeRows(t *testing.T, ctx context.Context, s *coherence.Session, m coherence.NamedMap[string, any], want map[string]any) {
	t.Helper()
	g := gomega.NewWithT(t)
	raw, err := coherence.GetNamedCache[string, pof.RawValue](s, m.Name())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer raw.Release()
	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	got := make(map[string]any)
	for row := range m.GetAll(ctx, keys) {
		g.Expect(row.Err).NotTo(gomega.HaveOccurred())
		g.Expect(got).NotTo(gomega.HaveKey(row.Key))
		got[row.Key] = row.Value
	}
	g.Expect(got).To(gomega.Equal(want))
	for row := range raw.GetAll(ctx, keys) {
		g.Expect(row.Err).NotTo(gomega.HaveOccurred())
		g.Expect(got).To(gomega.HaveKey(row.Key))
		frame, err := pof.Encode(want[row.Key])
		g.Expect(err).NotTo(gomega.HaveOccurred())
		if !bytes.Equal(row.Value.Bytes(), frame.Bytes()) {
			t.Fatalf("%s: got %x, want %x", row.Key, row.Value.Bytes(), frame.Bytes())
		}
		delete(got, row.Key)
	}
	g.Expect(got).To(gomega.BeEmpty())
}

func checkBigInteger(t *testing.T, ctx context.Context, s *coherence.Session, store string) {
	t.Helper()
	g := gomega.NewWithT(t)
	m, err := coherence.GetNamedMap[any, any](s, store+"-bigint-"+uuid.NewString())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer m.Release()
	one := pof.BigIntegerOf(1)
	large, err := pof.NewBigInteger(new(big.Int).Lsh(big.NewInt(1), 91))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(m.PutAll(ctx, map[any]any{one: one, int64(1): int64(1), large: large})).To(gomega.Succeed())
	for _, key := range []any{pof.BigIntegerOf(1), int64(1), large} {
		value, err := m.Get(ctx, key)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(value).To(gomega.HaveValue(gomega.Equal(key)))
		var matches []any
		for k, err := range coherence.StreamKeys(ctx, m, filters.Equal(extractors.Identity[any](), key)) {
			g.Expect(err).NotTo(gomega.HaveOccurred())
			matches = append(matches, k)
		}
		g.Expect(matches).To(gomega.Equal([]any{key}))
	}
	prev, err := m.Put(ctx, large, one)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(prev).To(gomega.HaveValue(gomega.Equal(large)))
	v, err := m.Get(ctx, large)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(v).To(gomega.HaveValue(gomega.Equal(one)))
}
