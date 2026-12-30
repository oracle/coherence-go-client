/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"math"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestLiveReducerKeys(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	session := accountSession(t, ctx, address, 2)
	for _, store := range []string{"pof", "java"} {
		t.Run(store, func(t *testing.T) {
			binary := pof.BinaryKey("\x00\xff")
			floats := []pof.FloatKey{pof.Float32NegativeZero, pof.Float64NegativeZero, pof.Float32NaN, pof.Float64NaN}
			reduceKeys(t, ctx, session, store, []pof.BinaryKey{binary})
			reduceKeys(t, ctx, session, store, floats)
			reduceKeys(t, ctx, session, store, []any{binary, float32(0), float64(0), floats[0], floats[1], floats[2], floats[3], int32(1), int64(1)})
		})
	}
}

func reduceKeys[K comparable](t *testing.T, ctx context.Context, s *c.Session, store string, keys []K) {
	t.Helper()
	g := gomega.NewWithT(t)
	m, err := c.GetNamedMap[K, int32](s, store+"-reduce-"+uuid.NewString())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { g.Expect(m.Destroy(ctx)).To(gomega.Succeed()) }()
	for i, k := range keys {
		_, err = m.Put(ctx, k, int32(i+1))
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	id := e.Identity[int32]()
	reduce := a.Reduce[K](id)
	check := func(result *a.AggregationResult[K, int32], err error) {
		t.Helper()
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(result).NotTo(gomega.BeNil())
		g.Expect(result.Entries).To(gomega.HaveLen(len(keys)))
		seen := map[K]bool{}
		for _, row := range result.Entries {
			g.Expect(row.Value).To(gomega.BeNumerically(">=", 1))
			g.Expect(row.Value).To(gomega.BeNumerically("<=", len(keys)))
			g.Expect(row.Key).To(gomega.Equal(keys[row.Value-1]))
			g.Expect(seen[row.Key]).To(gomega.BeFalse())
			seen[row.Key] = true
			g.Expect(m.Get(ctx, row.Key)).To(gomega.HaveValue(gomega.Equal(row.Value)))
		}
	}
	check(c.Aggregate(ctx, m, reduce))
	check(c.AggregateKeys(ctx, m, keys, reduce))
	check(c.Aggregate(ctx, m, a.Priority(0, 0, 0, reduce)))
	var scanned []K
	for key, err := range c.StreamKeys(ctx, m, filters.Always()) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		scanned = append(scanned, key)
	}
	g.Expect(scanned).To(gomega.ConsistOf(keys))
	for _, key := range scanned {
		v, err := m.Get(ctx, key)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(v).NotTo(gomega.BeNil())
	}
}

func TestReducerBinding(t *testing.T) {
	g := gomega.NewWithT(t)
	codec := pof.NewCodec(nil)
	id := e.Identity[any]()
	binary := pof.Binary{0, 255}
	key := pof.BinaryKey(binary)
	data := func(value any) []byte {
		v, err := pof.Encode(value)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		return v.Bytes()
	}
	pairs := pof.Map{{Key: binary, Value: binary}}
	reduce := a.Reduce[pof.BinaryKey](id)
	group := a.GroupBy(id, reduce)
	result, err := a.DecodePOFResult(group, codec, data(pof.Map{{Key: nil, Value: pairs}}))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result.Entries[0].Key).To(gomega.BeNil())
	g.Expect(result.Entries[0].Value.Entries[0]).To(gomega.Equal(a.Entry[pof.BinaryKey, any]{Key: key, Value: binary}))
	nested := a.Composite(a.GroupBy(id, a.Priority(0, 0, 0, reduce)), a.Count())
	frame := data([]any{pof.Map{{Key: binary, Value: pairs}}, int32(2)})
	out, err := a.DecodePOFResult(nested, codec, frame)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	labels := (*out)[0].(pof.ResultMap)
	g.Expect(labels[0].Key).To(gomega.Equal(binary))
	g.Expect(labels[0].Value.(pof.ResultMap)[0].Key).To(gomega.Equal(key))
	_, err = a.DecodePOFResult(a.Composite(a.Reduce[string](id)), codec, data([]any{pairs}))
	g.Expect(err).To(gomega.HaveOccurred())
	multi := a.Reducer[pof.FloatKey](e.MultiOf(id, id))
	values, err := a.DecodePOFResult(multi, codec, data(pof.Map{{Key: math.Copysign(0, -1), Value: []any{binary, nil}}}))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(values.Entries[0].Key).To(gomega.Equal(pof.Float64NegativeZero))
	for _, bad := range [][]byte{data(pof.Map{{Key: nil, Value: int32(1)}}), {0x15, 0x5b, 1, 0x6a, 0x41, 1}, {0x15, 0x5b, 1, 0x45, 0x7f, 0xf8, 0, 0, 0, 0, 0, 1, 0x41, 1}} {
		_, err = a.DecodePOFResult(a.Reduce[any](id), codec, bad)
		g.Expect(err).To(gomega.HaveOccurred())
	}
}

func TestReducerRegisteredKey(t *testing.T) {
	g := gomega.NewWithT(t)
	reduce := a.Reduce[compositeKey](e.Identity[int32]())
	// Embed the Java writer's property representation without re-encoding it.
	frame := append([]byte{0x15, 0x5b, 1}, identityFrames(t)["boxed1"][1:]...)
	frame = append(frame, 0x41, 1)
	_, err := a.DecodePOFResult(reduce, pof.NewCodec(keyRegistry(t, writeComposite)), frame)
	g.Expect(err).To(gomega.HaveOccurred())
	result, err := a.DecodePOFResult(reduce, pof.NewCodec(keyRegistry(t, writeBoxedComposite)), frame)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result.Entries[0].Key).To(gomega.Equal(compositeKey{"west", 1}))
}
