/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"testing"

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

func TestLiveLocalGetAll(t *testing.T) {
	runAggregationCases(t, "local-get-all", func(t *testing.T, ctx context.Context, _ *c.Session, m c.NamedMap[string, any], _, _ string) {
		g := gomega.NewWithT(t)
		g.Expect(m.PutAll(ctx, map[string]any{"n": nil, "z": int32(0), "v": int32(42)})).To(gomega.Succeed())
		all := filters.Always()
		full, err := c.NewContinuousQueryCache(ctx, m, all)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer full.Close()
		local, err := c.NewProjectedQueryCache(ctx, m, all, func(_ context.Context, v *any) (*string, error) {
			if v == nil {
				return nil, nil
			}
			present := "present"
			return &present, nil
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer local.Close()
		remote, err := c.NewExtractedQueryCache(ctx, m, all, extractors.Identity[int32]())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer remote.Close()
		keys := []string{"v", "n", "missing", "z", "n", "v"}
		values, err := full.GetAll(keys)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(values).To(gomega.HaveLen(3))
		g.Expect(values[0].Key).To(gomega.Equal("v"))
		g.Expect(*values[0].Value).To(gomega.BeNumerically("==", 42))
		g.Expect(values[1].Key).To(gomega.Equal("n"))
		g.Expect(values[1].Value).To(gomega.BeNil())
		g.Expect(*values[2].Value).To(gomega.BeNumerically("==", 0))
		verifyResident(t, local.GetAll, "present", "present")
		verifyResident(t, remote.GetAll, int32(42), int32(0))
		full.Close()
		_, err = full.GetAll(keys)
		g.Expect(err).To(gomega.MatchError(c.ErrViewClosed))
		verifyResident(t, remote.GetAll, int32(42), int32(0))
	})
}

func verifyResident[E comparable](t *testing.T, get func([]string) ([]c.Entry[string, *E], error), v, z E) {
	t.Helper()
	rows, err := get([]string{"v", "n", "missing", "z", "n", "v"})
	if err != nil || len(rows) != 3 || rows[0].Key != "v" || rows[0].Value == nil || *rows[0].Value != v ||
		rows[1].Key != "n" || rows[1].Value != nil || rows[2].Key != "z" || rows[2].Value == nil || *rows[2].Value != z {
		t.Fatal(rows, err)
	}
}
