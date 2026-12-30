/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

//go:embed testdata/association.hex
var associationFrames []byte

// The Java classes implement KeyAssociation and PartitionAwareKey respectively.
// The Go representations carry their ordinary portable fields only.
type childKey struct {
	Parent string
	ID     int64
}
type routedKey struct {
	Partition int32
	ID        int64
}

var child = childKey{"anchor", 1<<53 + 1}
var routed = routedKey{17, 1<<53 + 1}

func routeRegistry(t *testing.T) *pof.Registry {
	t.Helper()
	g := gomega.NewWithT(t)
	r := &pof.Registry{}
	g.Expect(pof.Register(r, 10007, 0, func(w *pof.Writer, k childKey) {
		w.Write(0, k.Parent)
		w.Write(1, k.ID)
	}, func(r *pof.Reader) childKey {
		return childKey{pof.Read[string](r, 0), pof.Read[int64](r, 1)}
	})).To(gomega.Succeed())
	g.Expect(pof.Register(r, 10008, 0, func(w *pof.Writer, k routedKey) {
		w.Write(0, k.Partition)
		w.Write(1, k.ID)
	}, func(r *pof.Reader) routedKey {
		return routedKey{pof.Read[int32](r, 0), pof.Read[int64](r, 1)}
	})).To(gomega.Succeed())
	return r
}

func TestAssociationFrames(t *testing.T) {
	g := gomega.NewWithT(t)
	g.Expect(fmt.Sprintf("%x", sha256.Sum256(associationFrames))).To(gomega.Equal("ac3b14031d1cb06c20115400c3b2a5022bb40a2d9ec9b123bf081e76d85b0e33"))
	codec := pof.NewCodec(routeRegistry(t))
	anchors := map[string]any{"String": "anchor", "Boolean": false, "Integer0": int32(0), "Integer1": int32(1), "Long": int64(1), "Child": child, "Routed": routed}
	for line := range strings.Lines(string(associationFrames)) {
		name, frame, _ := strings.Cut(strings.TrimSpace(line), " ")
		got, err := codec.MarshalControl(aboveTen().AssociatedWith(anchors[name]))
		g.Expect(err).NotTo(gomega.HaveOccurred(), name)
		g.Expect(hex.EncodeToString(got)).To(gomega.Equal(frame), name)
		delete(anchors, name)
	}
	g.Expect(anchors).To(gomega.BeEmpty())
}

func TestLiveAssociatedQueries(t *testing.T) {
	if os.Getenv("GO_POF_TEST_PEER") != "1" {
		t.Skip("requires Java partition oracle")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	for _, format := range []string{"json", "pof"} {
		t.Run(format, func(t *testing.T) {
			g := gomega.NewWithT(t)
			opts := []func(*coherence.SessionOptions){coherence.WithPlainText(), coherence.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), coherence.WithFormat(format)}
			reg := routeRegistry(t)
			if format == "pof" {
				opts = append(opts, coherence.WithPOFRegistry(reg))
			}
			s, err := coherence.NewSession(ctx, opts...)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			defer s.Close()
			checkNegotiated(t, s, format)
			for _, store := range []string{"pof", "java"} {
				anchors := map[string]any{"string": "anchor", "integer": int32(1)}
				if format == "pof" {
					anchors["long"] = int64(1)
					if store == "pof" {
						anchors["child"], anchors["routed"] = child, routed
					}
				}
				for kind, anchor := range anchors {
					t.Run(store+"/"+kind, func(t *testing.T) { checkPartitionQuery(t, ctx, s, format, store, kind, anchor) })
				}
			}
			if format == "pof" {
				checkRoutedKeys(t, ctx, s, pof.NewCodec(reg))
			}
		})
	}
}

func routePlan(t *testing.T, name, kind string) (int, string, string, string, string) {
	t.Helper()
	fmt.Println("PEER route", name, kind, "plan")
	var part int
	var a, b, c, outside string
	if _, err := fmt.Fscanln(os.Stdin, &part, &a, &b, &c, &outside); err != nil || part < 0 || len(map[string]bool{a: true, b: true, c: true, outside: true}) != 4 {
		t.Fatalf("invalid Java partition plan for %s: %v", kind, err)
	}
	return part, a, b, c, outside
}

func checkPartitionQuery(t *testing.T, ctx context.Context, s *coherence.Session, format, store, kind string, anchor any) {
	t.Helper()
	g := gomega.NewWithT(t)
	name := store + "-assoc-" + uuid.NewString()
	m, err := coherence.GetNamedCache[any, int32](s, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer m.Release()
	part, a, b, c, outside := routePlan(t, name, kind)
	g.Expect(m.PutAll(ctx, map[any]int32{a: 11, b: 11, c: 3, outside: 13})).To(gomega.Succeed())
	g.Expect(m.ContainsKey(ctx, anchor)).To(gomega.BeFalse())
	predicate := filters.Greater(extractors.Identity[int32](), 10).AssociatedWith(anchor)
	want := map[any]int32{a: 11, b: 11}
	for _, present := range []bool{false, true} {
		if present {
			_, err = m.Put(ctx, anchor, 14)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			if format == "json" && kind == "integer" {
				// JSON on an interface handle decodes numbers as float64.
				want[float64(1)] = 14
			} else {
				want[anchor] = 14
			}
		}
		checkScope(t, ctx, m, predicate, want)
		if kind == "string" {
			checkScope(t, ctx, m, filters.InPartitions(aboveTen(), 257, part), want)
			checkScope(t, ctx, m, filters.InPartitions(nil, 257), map[any]int32{})
		}
	}
}

func checkScope(t *testing.T, ctx context.Context, m coherence.NamedMap[any, int32], predicate filters.Filter, want map[any]int32) {
	t.Helper()
	g := gomega.NewWithT(t)
	var keys, expectedKeys []any
	var values, expectedValues []int32
	for k, v := range want {
		expectedKeys = append(expectedKeys, k)
		expectedValues = append(expectedValues, v)
	}
	for k, err := range coherence.StreamKeys(ctx, m, predicate) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		keys = append(keys, k)
	}
	g.Expect(keys).To(gomega.ConsistOf(expectedKeys))
	for v, err := range coherence.StreamValues(ctx, m, predicate) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(v).NotTo(gomega.BeNil())
		values = append(values, *v)
	}
	g.Expect(values).To(gomega.ConsistOf(expectedValues))
	got := map[any]int32{}
	for e, err := range coherence.StreamEntries(ctx, m, predicate) {
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(got).NotTo(gomega.HaveKey(e.Key))
		g.Expect(e.Value).NotTo(gomega.BeNil())
		got[e.Key] = *e.Value
	}
	g.Expect(got).To(gomega.Equal(want))
}

func checkRoutedKeys(t *testing.T, ctx context.Context, s *coherence.Session, codec *pof.Codec) {
	t.Helper()
	g := gomega.NewWithT(t)
	name := "pof-assoc-" + uuid.NewString()
	cache, err := coherence.GetNamedCache[any, int32](s, name)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer cache.Release()
	parent, _, _, _, _ := routePlan(t, name, "string")
	serializer := pof.NewKeySerializer[any](codec)
	keys := map[string]any{"child": child, "routed": routed}
	events := make(chan coherence.MapEvent[any, int32], 16)
	listener := coherence.NewMapListener[any, int32]().OnAny(func(e coherence.MapEvent[any, int32]) { events <- e })
	check := func(kind, op, want string) {
		t.Helper()
		fmt.Println("PEER route", name, kind, op)
		var frame, value string
		var part, natural int
		var inPart, inOther bool
		_, err := fmt.Fscanln(os.Stdin, &frame, &part, &natural, &value, &inPart, &inOther)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		raw, err := serializer.Serialize(keys[kind])
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(frame).To(gomega.Equal(hex.EncodeToString(raw)))
		g.Expect(part).To(gomega.Equal(map[string]int{"child": parent, "routed": 17}[kind]))
		g.Expect(natural).NotTo(gomega.Equal(part))
		g.Expect(inPart).To(gomega.Equal(want != "null"))
		g.Expect(inOther).To(gomega.BeFalse())
		g.Expect(value).To(gomega.Equal(want))
	}
	next := func(eventType coherence.MapEventType) any {
		t.Helper()
		var event coherence.MapEvent[any, int32]
		g.Eventually(events, 5*time.Second).Should(gomega.Receive(&event))
		g.Expect(event.Type()).To(gomega.Equal(eventType))
		k, err := event.Key()
		g.Expect(err).NotTo(gomega.HaveOccurred())
		return *k
	}
	for kind, k := range keys {
		g.Expect(cache.AddKeyListener(ctx, listener, k)).To(gomega.Succeed())
		check(kind, "put", "31")
		g.Expect(next(coherence.EntryInserted)).To(gomega.Equal(k))
		g.Expect(cache.Get(ctx, k)).To(gomega.HaveValue(gomega.Equal(int32(31))))
	}
	rows := map[any]int32{}
	for row := range cache.GetAll(ctx, []any{child, routed}) {
		g.Expect(row.Err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).NotTo(gomega.HaveKey(row.Key))
		rows[row.Key] = row.Value
	}
	g.Expect(rows).To(gomega.Equal(map[any]int32{child: 31, routed: 31}))
	g.Expect(cache.PutAll(ctx, map[any]int32{child: 32, routed: 32})).To(gomega.Succeed())
	g.Expect([]any{next(coherence.EntryUpdated), next(coherence.EntryUpdated)}).To(gomega.ConsistOf(child, routed))
	for kind, k := range keys {
		check(kind, "check", "32")
		g.Expect(cache.Remove(ctx, k)).To(gomega.HaveValue(gomega.Equal(int32(32))))
		g.Expect(next(coherence.EntryDeleted)).To(gomega.Equal(k))
		check(kind, "check", "null")
		g.Expect(cache.Put(ctx, k, 33)).To(gomega.BeNil())
		g.Expect(next(coherence.EntryInserted)).To(gomega.Equal(k))
		check(kind, "check", "33")
		check(kind, "remove", "null")
		g.Expect(next(coherence.EntryDeleted)).To(gomega.Equal(k))
		g.Expect(cache.ContainsKey(ctx, k)).To(gomega.BeFalse())
		g.Expect(cache.RemoveKeyListener(ctx, listener, k)).To(gomega.Succeed())
	}
	g.Expect(events).To(gomega.BeEmpty())
	g.Expect(cache.Size(ctx)).To(gomega.BeZero())
}
