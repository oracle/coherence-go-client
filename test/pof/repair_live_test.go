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
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
)

// Observe the restriction and upstream rows, before the client's intersection
// could hide a full scan or an unexpected key. Each probe uses one session
// with sequential queries. The relay also sees unrelated v1 messages.
type repairTrace struct {
	sync.Mutex
	id            int64
	filters, keys [][]byte
}

func (r *repairTrace) observe(method string, request bool, frame []byte) {
	r.Lock()
	defer r.Unlock()
	switch method {
	case v0.NamedCacheService_EntrySet_FullMethodName:
		if request {
			var q v0.EntrySetRequest
			if proto.Unmarshal(frame, &q) == nil {
				r.filters = append(r.filters, q.Filter)
			}
		} else {
			var row v0.Entry
			if proto.Unmarshal(frame, &row) == nil {
				r.keys = append(r.keys, row.Key)
			}
		}
	case v1.ProxyService_SubChannel_FullMethodName:
		if request {
			var req v1.ProxyRequest
			var op v1.NamedCacheRequest
			var q v1.QueryRequest
			if proto.Unmarshal(frame, &req) == nil && req.GetMessage().UnmarshalTo(&op) == nil &&
				op.Type == v1.NamedCacheRequestType_QueryEntries && op.Message.UnmarshalTo(&q) == nil {
				r.id = req.Id
				r.filters = append(r.filters, q.Filter)
			}
		} else {
			var resp v1.ProxyResponse
			var result v1.NamedCacheResponse
			var row v1.BinaryKeyAndValue
			if proto.Unmarshal(frame, &resp) == nil && resp.Id == r.id && resp.GetMessage().UnmarshalTo(&result) == nil &&
				result.Message.UnmarshalTo(&row) == nil {
				r.keys = append(r.keys, row.Key)
			}
		}
	}
}

func (r *repairTrace) take() ([][]byte, [][]byte) {
	r.Lock()
	defer r.Unlock()
	f, keys := r.filters, r.keys
	r.filters, r.keys = nil, nil
	return f, keys
}

// A fixed-schema key. The ordinary evolvable Account value contains pointers
// and future bytes and is deliberately unsuitable as a Go map key.
type accountKey struct {
	Owner    string
	Balance  int64
	Currency string
}

func TestLiveRepairKeys(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	for _, store := range []string{"pof", "java"} {
		t.Run(store, func(t *testing.T) {
			g := gomega.NewWithT(t)
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			reg := &pof.Registry{}
			g.Expect(pof.Register(reg, 10001, 0, writeComposite, readComposite)).To(gomega.Succeed())
			g.Expect(pof.Register(reg, 10002, 2, func(w *pof.Writer, k accountKey) {
				w.Write(0, k.Owner)
				w.Write(1, k.Balance)
				w.Write(2, k.Currency)
			}, func(r *pof.Reader) accountKey {
				return accountKey{pof.Read[string](r, 0), pof.Read[int64](r, 1), pof.Read[string](r, 2)}
			})).To(gomega.Succeed())
			trace := &repairTrace{}
			local, _ := startGapRelay(t, address, trace.observe)
			s, err := coherence.NewSession(ctx, coherence.WithAddress(local), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithPOFRegistry(reg))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			defer s.Close()
			checkNegotiated(t, s, "pof")
			cache, err := coherence.GetNamedCache[any, int32](s, store+"-repair-"+uuid.NewString())
			g.Expect(err).NotTo(gomega.HaveOccurred())
			keys := []any{true, "1", int16(1), int32(1), int64(1), pof.BigIntegerOf(1), pof.Octet(1), pof.Octet(255),
				float32(1), float64(1), int32(0), float32(0), float64(0), pof.Float32NegativeZero, pof.Float64NegativeZero,
				pof.Float32NaN, pof.Float64NaN, pof.BinaryKey("\x00\xff"), accountKey{"Ada", 1<<53 + 1, "EUR"}}
			if store == "pof" {
				keys = append(keys, compositeKey{"west", 1<<53 + 1})
			}
			values := map[any]int32{}
			for i, k := range keys {
				values[k] = int32(11 + i)
			}
			for i := len(keys); i < 32; i++ {
				values[fmt.Sprintf("other-%d", i)] = 99
			}
			g.Expect(cache.PutAll(ctx, values)).To(gomega.Succeed())
			predicate := filters.Greater(extractors.Identity[int32](), int32(10))
			codec := pof.NewCodec(reg)
			// Prove the full image contains every distinct identity, including the
			// unrelated matches which a filtered scan would also have returned.
			view, err := coherence.NewContinuousQueryCache(ctx, cache, predicate)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			snapshot, err := view.Snapshot()
			view.Close()
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(snapshot).To(gomega.Equal(values))
			scans, entries := trace.take()
			g.Expect(scans).To(gomega.HaveLen(1))
			g.Expect(entries).To(gomega.HaveLen(32))

			serializer := pof.NewKeySerializer[any](codec)
			verify := func(batch []any, matches bool) {
				t.Helper()
				want := map[any]int32{}
				var frames [][]byte
				if matches {
					for _, k := range batch {
						want[k] = values[k]
						frame, err := serializer.Serialize(k)
						g.Expect(err).NotTo(gomega.HaveOccurred())
						frames = append(frames, frame)
					}
				}
				expected, err := codec.MarshalControl(filters.InKeySet(predicate, batch...))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				got, err := coherence.ReconcileEntries(ctx, cache, predicate, append(batch[:len(batch):len(batch)], batch[0]))
				g.Expect(err).NotTo(gomega.HaveOccurred(), "batch %v", batch)
				f, rows := trace.take()
				g.Expect(f).To(gomega.Equal([][]byte{expected}))
				g.Expect(rows).To(gomega.ConsistOf(frames))
				g.Expect(got).To(gomega.Equal(want))
			}
			verify(keys, true)
			for _, k := range keys {
				verify([]any{k}, true)
				_, err = cache.Put(ctx, k, 0)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				verify([]any{k}, false)
				_, err = cache.Remove(ctx, k)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				verify([]any{k}, false)
				_, err = cache.Put(ctx, k, values[k])
				g.Expect(err).NotTo(gomega.HaveOccurred())
			}
			verify(keys, true)
			t.Logf("verified %d restricted keys and two mixed batches", len(keys))
		})
	}
}
