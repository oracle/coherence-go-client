/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
)

func TestLiveBundledWrites(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires split storage and proxy")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				g := gomega.NewWithT(t)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				name := store + "-group-writes-" + uuid.NewString()
				open := func() coherence.NamedCache[any, any] {
					s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
					g.Expect(err).NotTo(gomega.HaveOccurred())
					t.Cleanup(s.Close)
					checkNegotiated(t, s, format)
					m, err := coherence.GetNamedCache[any, any](s, name)
					g.Expect(err).NotTo(gomega.HaveOccurred())
					return m
				}
				m, peer := open(), open()
				defer func() { g.Expect(peer.Destroy(ctx)).To(gomega.Succeed()) }()
				near, err := coherence.NewNearReader(ctx, m)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer near.Close()
				b, err := coherence.NewWriteBundler(m, 4, 25*time.Millisecond)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer b.Close()
				var left, right any = int64(1 << 53), int64(1<<53 + 1)
				if format == "pof" {
					left, right = int32(1), int64(1)
				}
				_, err = m.Put(ctx, "<&>", "prior")
				g.Expect(err).NotTo(gomega.HaveOccurred())
				g.Expect(near.Get(ctx, "<&>")).To(gomega.HaveValue(gomega.Equal("prior")))
				run := func(write bool) {
					done := make(chan error, 4)
					for k, v := range map[any]any{left: "a", right: "b", "<&>": false, "null": nil} {
						go func() {
							if write {
								done <- b.Put(ctx, k, v)
							} else {
								done <- b.Remove(ctx, k)
							}
						}()
					}
					for range 4 {
						g.Expect(<-done).To(gomega.Succeed())
					}
				}
				run(true)
				g.Expect(peer.Size(ctx)).To(gomega.Equal(4))
				g.Expect(peer.Get(ctx, left)).To(gomega.HaveValue(gomega.Equal("a")))
				g.Expect(peer.Get(ctx, right)).To(gomega.HaveValue(gomega.Equal("b")))
				g.Expect(peer.ContainsKey(ctx, "null")).To(gomega.BeTrue())
				g.Expect(peer.Get(ctx, "null")).To(gomega.BeNil())
				g.Expect(near.Get(ctx, "<&>")).To(gomega.HaveValue(gomega.Equal(false)))
				run(false)
				g.Expect(peer.Size(ctx)).To(gomega.Equal(0))
				g.Expect(near.Get(ctx, "<&>")).To(gomega.BeNil())
				g.Expect(b.Remove(ctx, "absent")).To(gomega.Succeed())
				b.Close()
				g.Expect(b.Put(ctx, "closed", 1)).To(gomega.MatchError(coherence.ErrWriteBundlerClosed))
				g.Expect(peer.Size(ctx)).To(gomega.Equal(0))
			})
		}
	}
}
