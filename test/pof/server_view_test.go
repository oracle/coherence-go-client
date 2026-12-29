/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestExtractedViewRepair(t *testing.T) {
	g := gomega.NewWithT(t)
	p, s := startViewProxy(t)
	m, err := coherence.GetNamedMap[string, any](s, "test")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	for _, bad := range []extractors.ValueExtractor[any, string]{nil, extractors.Key[string](), extractors.Extract[string]("name()")} {
		_, err := coherence.NewExtractedQueryCache(t.Context(), m, filters.Always(), bad)
		g.Expect(err).To(gomega.HaveOccurred())
	}
	done := make(chan error, 1)
	var v *coherence.ProjectedQueryCache[string, any, string]
	go func() {
		var e error
		v, e = coherence.NewExtractedQueryCache(t.Context(), m, filters.Always(), extractors.Extract[string]("owner"))
		done <- e
	}()
	p.subscription(t, 0x14).ack(t)
	up := p.next(t)
	var event struct {
		Filter      struct{ Mask int }
		Transformer struct{ ExtractorNew struct{ Name string } }
	}
	g.Expect(json.Unmarshal(up.filter[1:], &event)).To(gomega.Succeed())
	g.Expect(event.Filter.Mask).To(gomega.Equal(0x29))
	g.Expect(event.Transformer.ExtractorNew.Name).To(gomega.Equal("owner"))
	g.Expect(up.listener.Lite).To(gomega.BeFalse())
	up.ack(t)
	scan, _ := p.query(t, 0)
	g.Expect(bytes.Contains(scan.agent, []byte("ExtractorProcessor"))).To(gomega.BeTrue())
	scan.row(t, "k", `"first"`)
	up.update(t, "k", `{"owner":"source"}`)
	scan.ack(t)
	repair, keys := p.query(t, 1)
	g.Expect(keys).To(gomega.Equal([]string{"k"}))
	g.Expect(repair.agent).To(gomega.Equal(scan.agent))
	repair.row(t, "k", `"last"`)
	select {
	case <-done:
		t.Fatal("published before Complete")
	default:
	}
	repair.ack(t)
	g.Eventually(done, 4*time.Second).Should(gomega.Receive(&err))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer v.Close()
	value, present, err := v.Get("k")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(present).To(gomega.BeTrue())
	g.Expect(value).To(gomega.HaveValue(gomega.Equal("last")))
	// An untransformed event must never be interpreted as the projection,
	// even if it happens to have the expected result type.
	up.update(t, "k", `"not a projection"`)
	repair, _ = p.query(t, 1)
	g.Expect(repair.agent).To(gomega.Equal(scan.agent))
	repair.row(t, "k", "null")
	repair.ack(t)
	g.Eventually(func() bool { value, ok, err := v.Get("k"); return err == nil && ok && value == nil }, 4*time.Second).Should(gomega.BeTrue())
}
