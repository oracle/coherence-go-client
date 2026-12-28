/*
 * Copyright (c) 2023, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package standalone

import (
	"context"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/test/internal/indexcheck"
	"github.com/oracle/coherence-go-client/v2/test/utils"
)

// TestIndexAgainstMapAndCache checks the plan, actual lookup cost and
// resulting keys on the standalone cluster, including the TLS configurations.
func TestIndexAgainstMapAndCache(t *testing.T) {
	session, err := utils.GetSession()
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	for _, handle := range []string{"NamedMap", "NamedCache"} {
		for _, mode := range []string{"natural", "safe", "unordered"} {
			t.Run(handle+"RunTestIndex/"+mode, func(t *testing.T) {
				g := gomega.NewWithT(t)
				name := "index-" + handle + "-" + mode
				var m coherence.NamedMap[int, utils.Person]
				if handle == "NamedMap" {
					m = GetNamedMap[int, utils.Person](g, session, name)
				} else {
					m = GetNamedCache[int, utils.Person](g, session, name)
				}
				defer m.Release()
				runIndex(t, m, mode)
			})
		}
	}
}

func runIndex(t *testing.T, m coherence.NamedMap[int, utils.Person], mode string) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	g := gomega.NewWithT(t)
	rows := map[int]utils.Person{
		1: {ID: 1}, 2: {ID: 2}, 3: {ID: 3}, 4: {ID: 3}, 5: {ID: 4},
	}
	g.Expect(m.PutAll(ctx, rows)).To(gomega.Succeed())
	id := extractors.Extract[int]("id")
	predicate := filters.Equal(id, 3)
	check := func(phase string, state indexcheck.State, keys ...int) {
		t.Helper()
		if err := indexcheck.Check(ctx, m, m, predicate, "id", state, len(rows), keys...); err != nil {
			t.Fatalf("%s: %v", phase, err)
		}
	}
	check("before add", indexcheck.Absent, 3, 4)
	state := indexcheck.Ordered
	switch mode {
	case "safe":
		// Compare the extracted integers directly. Extracting id a second
		// time asks Java to call Integer.id and can cause the index to be dropped.
		g.Expect(coherence.AddIndexWithComparator(ctx, m, id, extractors.Safe[int](true))).To(gomega.Succeed())
	case "natural":
		g.Expect(coherence.AddIndex(ctx, m, id, true)).To(gomega.Succeed())
	case "unordered":
		state = indexcheck.Unordered
		g.Expect(coherence.AddIndex(ctx, m, id, false)).To(gomega.Succeed())
	}
	check("after add", state, 3, 4)
	_, err := m.Put(ctx, 1, utils.Person{ID: 3})
	g.Expect(err).NotTo(gomega.HaveOccurred())
	check("after update", state, 1, 3, 4)
	g.Expect(coherence.RemoveIndex(ctx, m, extractors.Extract[int]("id"))).To(gomega.Succeed())
	check("after remove", indexcheck.Absent, 1, 3, 4)
}
