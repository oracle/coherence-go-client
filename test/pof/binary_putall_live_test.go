/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// With oracle/coherence#255 the proxy can acknowledge a two-entry write
// and the size can be right even though both keys and both values changed.
// Observe every row through a separate unfiltered v0 stream before checking
// direct reads through the writer. No Go key decoder runs on the observer.
func TestLiveBinaryPutAll(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires the split-member Java fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	g := gomega.NewWithT(t)
	s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat("pof"))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer s.Close()
	checkNegotiated(t, s, "pof")
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { g.Expect(conn.Close()).To(gomega.Succeed()) }()
	observer := v0.NewNamedCacheServiceClient(conn)
	bin := pof.BinaryKey("\x00\xff")
	mixed := map[any]int32{"one": 11, bin: 12}
	cases := []struct {
		name       string
		entries    map[any]int32
		individual bool
		want       []string
	}{
		{"single", map[any]int32{bin: 12}, false, []string{"154c0200ff=15410c"}},
		{"strings", map[any]int32{"one": 11, "two": 12}, false, []string{"154e036f6e65=15410b", "154e0374776f=15410c"}},
		{"individual", mixed, true, []string{"154e036f6e65=15410b", "154c0200ff=15410c"}},
		{"mixed", mixed, false, []string{"154e036f6e65=15410b", "154c0200ff=15410c"}},
		{"binary", map[any]int32{bin: 11, pof.BinaryKey("xy"): 12}, false, []string{"154c0200ff=15410b", "154c027879=15410c"}},
		{"empty", map[any]int32{"one": 11, pof.BinaryKey(""): 12}, false, []string{"154e036f6e65=15410b", "154c00=15410c"}},
	}
	for _, store := range []string{"pof", "java"} {
		for _, tc := range cases {
			t.Run(store+"/"+tc.name, func(t *testing.T) {
				if store == "java" && s.GetProtocolVersion() == 1 && os.Getenv("GO_POF_KNOWN_255") == "1" &&
					!tc.individual && len(tc.entries) > 1 {
					for key := range tc.entries {
						if _, binary := key.(pof.BinaryKey); binary {
							t.Skip("oracle/coherence#255 affects this ConverterMap class")
						}
					}
				}
				g := gomega.NewWithT(t)
				cache := store + "-binary-putall-" + uuid.NewString()
				m, err := coherence.GetNamedMap[any, int32](s, cache)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer func() { g.Expect(m.Destroy(ctx)).To(gomega.Succeed()) }()
				if tc.individual {
					for key, value := range tc.entries {
						_, err = m.Put(ctx, key, value)
						g.Expect(err).NotTo(gomega.HaveOccurred())
					}
				} else {
					g.Expect(m.PutAll(ctx, tc.entries)).To(gomega.Succeed())
				}
				checkStoredFrames(t, ctx, observer, cache, tc.want)
				for key, value := range tc.entries {
					read, err := m.Get(ctx, key)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					g.Expect(read).To(gomega.HaveValue(gomega.Equal(value)))
				}
			})
		}
	}
}

// Read the complete unfiltered image over the independent v0 connection.
// Comparing pairs catches changed keys, dropped rows and duplicated values.
func checkStoredFrames(t *testing.T, ctx context.Context, observer v0.NamedCacheServiceClient, cache string, want []string) {
	t.Helper()
	g := gomega.NewWithT(t)
	stream, err := observer.EntrySet(ctx, &v0.EntrySetRequest{Cache: cache, Format: "pof"})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	var got []string
	for {
		row, err := stream.Recv()
		if err == io.EOF {
			break
		}
		g.Expect(err).NotTo(gomega.HaveOccurred())
		got = append(got, fmt.Sprintf("%x=%x", row.Key, row.Value))
	}
	g.Expect(got).To(gomega.ConsistOf(want))
}
