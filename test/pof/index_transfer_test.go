/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/test/internal/indexcheck"
)

type transferCase struct {
	source, observer parityMap
	store, history   string
}

const firstBalance int64 = 1 << 32

func (c transferCase) value(n int64) any {
	if c.source.GetSession().GetOptions().Format == "pof" {
		return account{Owner: "Ada", Balance: firstBalance + n}
	}
	return map[string]any{"@class": "account", "owner": "Ada", "balance": firstBalance + n}
}

func TestIndexTransfer(t *testing.T) {
	address := os.Getenv("GO_INDEX_TRANSFER")
	if address == "" {
		t.Skip("requires interop.py --transfer-only")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	g := gomega.NewWithT(t)
	observer, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer observer.Close()
	checkNegotiated(t, observer, "json")

	ex := extractors.Extract[int64]("balance")
	equal := filters.Equal(ex, firstBalance+1)
	greater := filters.Greater(ex, firstBalance+1)
	var cases []transferCase
	var eq, gt []string
	for i := range 32 {
		key := fmt.Sprintf("k%02d", i)
		switch i % 4 {
		case 1:
			eq = append(eq, key)
		case 2, 3:
			gt = append(gt, key)
		}
	}
	add := func(m parityMap) {
		g.Expect(coherence.AddIndexWithComparator(ctx, m, ex, extractors.Safe[int64](true))).To(gomega.Succeed())
	}
	for _, s := range []*coherence.Session{observer, accountSession(t, ctx, address, 2)} {
		for _, store := range []string{"pof", "java"} {
			for _, history := range []string{"retained", "removed", "read", "writes"} {
				name := store + "-transfer-" + s.GetOptions().Format + "-" + history
				m, err := coherence.GetNamedCache[string, any](s, name)
				g.Expect(err).NotTo(gomega.HaveOccurred())
				var record parityMap = m
				if s != observer {
					record, err = coherence.GetNamedMap[string, any](observer, name)
					g.Expect(err).NotTo(gomega.HaveOccurred())
				}
				c := transferCase{m, record, store, history}
				cases = append(cases, c)
				rows := map[string]any{}
				for i := range 32 {
					rows[fmt.Sprintf("k%02d", i)] = c.value(int64(i % 4))
				}
				g.Expect(m.PutAll(ctx, rows)).To(gomega.Succeed())
				switch history {
				case "retained", "removed":
					add(m)
					g.Expect(indexcheck.Check(ctx, c.source, record, equal, "balance", indexcheck.Ordered, 32, eq...)).To(gomega.Succeed())
					if history == "removed" {
						g.Expect(coherence.RemoveIndex(ctx, c.source, ex)).To(gomega.Succeed())
					}
				case "read":
					g.Expect(indexcheck.CheckKeys(ctx, c.source, equal, eq...)).To(gomega.Succeed())
				}
			}
		}
	}

	input := bufio.NewScanner(os.Stdin)
	peer := func(t *testing.T, command string) string {
		t.Helper()
		fmt.Println("PEER", command)
		if !input.Scan() {
			t.Fatalf("missing %s reply: %v", command, input.Err())
		}
		return input.Text()
	}
	owners := duringJoin(t, ctx, cases, equal, greater, eq, gt, func() string { return peer(t, "join") })
	masks := strings.Fields(owners)
	g.Expect(masks).To(gomega.HaveLen(2))
	for _, c := range cases {
		mask := masks[0]
		if c.store == "java" {
			mask = masks[1]
		}
		g.Expect(mask).To(gomega.MatchRegexp("^[01]{32}$"))
		g.Expect(mask).To(gomega.ContainSubstring("0"))
		g.Expect(mask).To(gomega.ContainSubstring("1"))
		if c.history != "retained" {
			add(c.source)
		}
		t.Run(c.source.Name(), func(t *testing.T) {
			// The peer verifies both Java class origins, both owned indexes
			// and both primary key sets before reporting the original owner's
			// unscoped status. Only a known #244 build can return partial.
			status := peer(t, "index "+c.source.Name())
			if status != "complete" && !(status == "partial" && (c.history == "removed" || c.history == "read")) {
				t.Fatalf("unexpected original member unscoped index: %s", status)
			}
			c.check(t, ctx, mask, status, equal, "equal", eq)
			c.check(t, ctx, mask, status, greater, "range", gt)
			_, err := c.source.Put(ctx, "k00", c.value(1))
			if err != nil {
				t.Fatal(err)
			}
			updated := append(slices.Clone(eq), "k00")
			c.check(t, ctx, mask, status, equal, "updated", updated)
			if err = coherence.RemoveIndex(ctx, c.source, ex); err != nil {
				t.Fatal(err)
			}
			c.check(t, ctx, mask, "absent", equal, "removed", updated)
		})
	}
}

// Only query retained indexes. An unindexed read of a control cache would
// itself change its pre-transfer history. Buffer timings until the harness
// has finished polling ownership so a full stdout pipe cannot stall queries.
func duringJoin(t *testing.T, ctx context.Context, cases []transferCase, equal, greater filters.Filter, eq, gt []string, join func() string) string {
	var ready, done sync.WaitGroup
	stop := make(chan struct{})
	defer done.Wait()
	defer close(stop)
	for _, c := range cases {
		if c.history != "retained" {
			continue
		}
		ready.Add(1)
		done.Go(func() {
			var times [][2]int64
			started := sync.OnceFunc(ready.Done)
			defer started() // also unblock the coordinator on an early query error
			for {
				select {
				case <-stop:
					data, err := json.Marshal(times)
					if err != nil {
						t.Error(err)
						return
					}
					fmt.Printf("QUERIES %s %s %s\n", c.store, c.source.GetSession().GetOptions().Format, data)
					return
				default:
				}
				start := time.Now().UnixMicro()
				if err := indexcheck.CheckKeys(ctx, c.source, equal, eq...); err != nil {
					t.Errorf("%s during join: %v", c.source.Name(), err)
					return
				}
				middle := time.Now().UnixMicro()
				if err := indexcheck.CheckKeys(ctx, c.source, greater, gt...); err != nil {
					t.Errorf("%s during join: %v", c.source.Name(), err)
					return
				}
				times = append(times, [2]int64{start, middle}, [2]int64{middle, time.Now().UnixMicro()})
				started()
			}
		})
	}
	ready.Wait()
	if t.Failed() {
		t.FailNow()
	}
	return join()
}

func (c transferCase) check(t *testing.T, ctx context.Context, mask, status string, f filters.Filter, phase string, want []string) {
	t.Helper()
	state := indexcheck.Ordered
	if phase == "removed" {
		state = indexcheck.Absent
	}
	cost, err := indexcheck.Observe(ctx, c.source, c.observer, f, "balance", state, 32, want...)
	if err != nil {
		t.Fatalf("%s: %v", phase, err)
	}
	data, err := json.Marshal(map[string]any{
		"cache": c.source.Name(), "phase": phase, "unscoped": status,
		"original": mask, "trace": cost, "matches": len(want),
	})
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("TRANSFER", string(data))
	if status != "partial" {
		if err = cost.Check(state, 32, len(want)); err != nil {
			t.Fatalf("%s: %v", phase, err)
		}
		return
	}
	// oracle/coherence#244: the original member's unscoped index is
	// partial even though its owned-partition index is complete.
	old := strings.Count(mask, "1")
	matched := 0
	for i, b := range mask {
		if b == '1' && slices.Contains(want, fmt.Sprintf("k%02d", i)) {
			matched++
		}
	}
	expected := indexcheck.Cost{Retained: old + len(want) - matched, Scanned: old, ScanMatches: matched}
	if cost != expected {
		t.Fatalf("%s: got %+v, expected %+v", phase, cost, expected)
	}
}
