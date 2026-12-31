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

	"github.com/onsi/gomega"
	c "github.com/oracle/coherence-go-client/v2/coherence"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// These records exist only in the local projection. The backing cache and
// shared Java fixture still receive the existing int32/null source values.
type localProjectedDetail struct {
	Enabled bool  `json:"enabled"`
	Small   int16 `json:"small"`
	Tiny    int8  `json:"tiny"`
}

type localProjectedRecord struct {
	Detail  *localProjectedDetail `json:"detail"`
	Literal bool                  `json:"detail.enabled"`
}

func localProjectionRegistry(t *testing.T) *pof.Registry {
	t.Helper()
	reg := processorRegistry(t)
	if err := pof.Register(reg, 40020, 0, func(w *pof.Writer, v localProjectedDetail) {
		w.Write(0, v.Enabled)
		w.Write(1, v.Small)
		// The existing POF codec has no int8 primitive. This local binding
		// explicitly stores the test field as a short; it adds no wire type.
		w.Write(2, int16(v.Tiny))
	}, func(r *pof.Reader) localProjectedDetail {
		return localProjectedDetail{pof.Read[bool](r, 0), pof.Read[int16](r, 1), int8(pof.Read[int16](r, 2))}
	}); err != nil {
		t.Fatal(err)
	}
	if err := pof.Register(reg, 40021, 0, func(w *pof.Writer, v localProjectedRecord) {
		if v.Detail == nil {
			w.WriteObject(0, nil)
		} else {
			w.WriteObject(0, *v.Detail)
		}
		w.Write(1, v.Literal)
	}, func(r *pof.Reader) localProjectedRecord {
		v := localProjectedRecord{Literal: pof.Read[bool](r, 1)}
		if detail, present := pof.ReadOptional[localProjectedDetail](r, 0); present {
			v.Detail = &detail
		}
		return v
	}); err != nil {
		t.Fatal(err)
	}
	return reg
}

func TestLocalProjectionCodec(t *testing.T) {
	for _, codec := range []c.Serializer[localProjectedRecord]{c.NewSerializer[localProjectedRecord]("json"), pof.NewSerializer[localProjectedRecord](pof.NewCodec(localProjectionRegistry(t)))} {
		for _, value := range []localProjectedRecord{{}, {Detail: &localProjectedDetail{false, -32768, -128}, Literal: true}, {Detail: &localProjectedDetail{true, 32767, 127}}} {
			g := gomega.NewWithT(t)
			frame, err := codec.Serialize(value)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(codec.Deserialize(frame)).To(gomega.HaveValue(gomega.Equal(value)))
		}
	}
}

func TestLiveLocalEntryFilters(t *testing.T) {
	runAggregationCases(t, "entry-filters", func(t *testing.T, ctx context.Context, s *c.Session, m c.NamedMap[string, any], format, _ string) {
		g := gomega.NewWithT(t)
		if format == "pof" {
			// The projected record is local to the view. Storage sees only scalars.
			var err error
			s, err = c.NewSession(ctx, c.WithAddress(os.Getenv("GO_POF_TEST_ADDRESS")), c.WithPlainText(), c.WithFormat(format), c.WithPOFRegistry(localProjectionRegistry(t)))
			g.Expect(err).NotTo(gomega.HaveOccurred())
			defer s.Close()
			checkNegotiated(t, s, format)
		}
		source, err := c.GetNamedCache[string, int32](s, m.Name())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(source.PutAll(ctx, map[string]int32{"a": 7, "b": 31, "c": 7, "d": -1, "x": 8})).To(gomega.Succeed())
		_, err = m.Put(ctx, "n", nil)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		view, err := c.NewContinuousQueryCache(ctx, source, f.Always())
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer view.Close()
		id, key := e.Identity[int32](), e.Key[string]()
		allowed := f.In(key, []string{"a", "b", "c", "d", "n", "missing"})
		rows, err := c.SelectLocalEntries(view, f.And(allowed, f.Greater(id, 0)), id, true)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(rows).To(gomega.HaveLen(3))
		g.Expect([]string{rows[0].Key, rows[1].Key, rows[2].Key}).To(gomega.Equal([]string{"a", "c", "b"}))
		idx, err := c.IndexBy(ctx, view, func(_ context.Context, n *int32) (*int32, error) { return n, nil }, 2048)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer idx.Close()
		residual, err := f.CompileLocalEntry[string, int32](allowed)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		lo := int32(0)
		g.Expect(c.SelectIndexed(residual, c.IndexRange(idx, &lo, nil, false, false))).To(gomega.Equal(rows))
		projected, err := c.NewProjectedQueryCache(ctx, source, f.Always(), func(_ context.Context, n *int32) (*processorItem, error) {
			if n == nil {
				return nil, nil
			}
			return &processorItem{Score: *n, Version: 1}, nil
		})
		g.Expect(err).NotTo(gomega.HaveOccurred())
		defer projected.Close()
		score := e.Extract[int32]("Score")
		scope := f.All(allowed, f.Or(f.IsNil(score), f.Between(score, 7, 31)))
		records, err := c.SelectLocalEntries(projected, scope, score, false)
		g.Expect(err).NotTo(gomega.HaveOccurred())
		g.Expect(records).To(gomega.HaveLen(4))
		g.Expect([]string{records[0].Key, records[1].Key, records[2].Key, records[3].Key}).To(gomega.Equal([]string{"b", "a", "c", "n"}))
		g.Expect(records[3].Value).To(gomega.BeNil())
		records[0].Value.Score = 0
		view.Close()
		_, err = c.SelectLocalEntries(view, allowed, key, true)
		g.Expect(err).To(gomega.MatchError(c.ErrViewClosed))
		g.Expect(c.SelectLocalEntries(projected, f.Equal(score, 31), key, true)).To(gomega.HaveLen(1))
		checkNestedLocalSelection(t, ctx, source)
	})
}

func checkNestedLocalSelection(t *testing.T, ctx context.Context, source c.NamedMap[string, int32]) {
	t.Helper()
	g := gomega.NewWithT(t)
	view, err := c.NewProjectedQueryCache(ctx, source, f.Always(), func(_ context.Context, value *int32) (*localProjectedRecord, error) {
		if value == nil {
			return nil, nil
		}
		if *value < 0 {
			return &localProjectedRecord{}, nil
		}
		return &localProjectedRecord{Detail: &localProjectedDetail{*value >= 31, int16(*value), int8(*value)}, Literal: true}, nil
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer view.Close()
	enabled := e.Extract[bool]("detail.enabled")
	small := e.Extract[int16]("detail.small")
	tiny := e.Extract[int8]("detail.tiny")
	selected := f.Or(f.IsNil(enabled), f.And(f.In(tiny, []int8{7, 31}), f.Between(small, 7, 31)))
	rows, err := c.SelectLocalEntries(view, selected, enabled, false)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(rows).To(gomega.HaveLen(5))
	g.Expect([]string{rows[0].Key, rows[1].Key, rows[2].Key, rows[3].Key, rows[4].Key}).To(gomega.Equal([]string{"b", "a", "c", "d", "n"}))
	g.Expect(rows[3].Value.Detail).To(gomega.BeNil())
	g.Expect(rows[4].Value).To(gomega.BeNil())
	rows[0].Value.Detail.Tiny = 0
	g.Expect(c.SelectLocalEntries(view, f.Equal(tiny, 31), small, true)).To(gomega.HaveLen(1))
	g.Expect(c.SelectLocalEntries(view, f.Equal(e.Universal[bool]("detail.enabled"), true), small, true)).To(gomega.HaveLen(4))
	_, err = c.SelectLocalEntries(view, f.Equal(e.Extract[int32]("detail.small"), 7), small, true)
	g.Expect(err).To(gomega.HaveOccurred())
}
