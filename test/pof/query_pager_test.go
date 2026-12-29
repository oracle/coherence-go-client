/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestPagerFreezeAndTerminal(t *testing.T) {
	g := gomega.NewWithT(t)
	p, s := startViewProxy(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	m, err := coherence.GetNamedMap[string, int32](s, "test")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	_, err = coherence.NewKeyPager(m, nil, 0)
	g.Expect(err).To(gomega.HaveOccurred())
	_, err = coherence.NewKeyPager(m, filters.InKeySet(filters.Always(), "x"), 1)
	g.Expect(err).To(gomega.HaveOccurred())
	_, err = coherence.NewValuePager(m, nil, 1, coherence.QueryOrder{})
	g.Expect(err).To(gomega.HaveOccurred())

	keys := []string{"x", "y"}
	pager, err := coherence.NewEntryPager(m, filters.In(extractors.Key[string](), keys), 2)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	keys[0] = "changed"
	done := make(chan error, 1)
	var rows []coherence.Entry[string, *int32]
	run := func() {
		var e error
		rows, e = pager.Next(ctx)
		done <- e
	}
	go run()
	first := p.next(t)
	var request struct {
		Page, PageSize int
		Filter         struct{ Value []string }
	}
	g.Expect(json.Unmarshal(first.filter[1:], &request)).To(gomega.Succeed())
	g.Expect(request.Page).To(gomega.BeZero())
	g.Expect(request.PageSize).To(gomega.Equal(2))
	g.Expect(request.Filter.Value).To(gomega.Equal([]string{"x", "y"}))
	first.row(t, "x", "0")
	first.reject(t)
	g.Eventually(done, 4*time.Second).Should(gomega.Receive(&err))
	g.Expect(err).To(gomega.HaveOccurred())
	g.Expect(rows).To(gomega.BeNil())
	go run()
	retry := p.next(t)
	g.Expect(retry.filter).To(gomega.Equal(first.filter))
	retry.row(t, "x", "null")
	retry.ack(t)
	g.Eventually(done, 4*time.Second).Should(gomega.Receive(&err))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(rows).To(gomega.HaveLen(1))
	g.Expect(rows[0].Value).To(gomega.BeNil())
}
