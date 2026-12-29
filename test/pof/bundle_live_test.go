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

func TestLiveBundledReads(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires split storage and proxy")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				g := gomega.NewWithT(t)
				ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
				defer cancel()
				s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat(format))
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer s.Close()
				checkNegotiated(t, s, format)
				m, err := coherence.GetNamedCache[any, any](s, store+"-bundle-"+uuid.NewString())
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer func() { g.Expect(m.Destroy(ctx)).To(gomega.Succeed()) }()
				var a, b any = int64(1 << 53), int64(1<<53 + 1)
				if format == "pof" {
					a, b = int32(1), int64(1)
				}
				for k, v := range map[any]any{a: "a", b: "b", "null": nil, "<&>": false} {
					_, err = m.Put(ctx, k, v)
					g.Expect(err).NotTo(gomega.HaveOccurred())
				}
				keys := []any{a, b, "null", "absent", b, "<&>"}
				reader, err := coherence.NewReadBundler(m, len(keys), time.Second)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				defer reader.Close()
				type response struct {
					i   int
					v   *any
					ok  bool
					err error
				}
				results := make(chan response, len(keys))
				for i, key := range keys {
					go func() {
						v, ok, err := reader.Get(ctx, key)
						results <- response{i, v, ok, err}
					}()
				}
				for range keys {
					r := <-results
					g.Expect(r.err).NotTo(gomega.HaveOccurred())
					g.Expect(r.ok).To(gomega.Equal(r.i != 3))
					switch r.i {
					case 2, 3:
						g.Expect(r.v).To(gomega.BeNil())
					default:
						g.Expect(r.v).NotTo(gomega.BeNil())
						g.Expect(*r.v).To(gomega.Equal([]any{"a", "b", nil, nil, "b", false}[r.i]))
					}
				}
				reader.Close()
				g.Expect(m.Get(ctx, b)).To(gomega.HaveValue(gomega.Equal("b")))
			})
		}
	}
}
