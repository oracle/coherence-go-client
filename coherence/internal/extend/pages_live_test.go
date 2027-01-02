/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func testNumberedPages(t *testing.T, ctx context.Context, s *coherence.Session, classes, jar string, port uint16) {
	t.Helper()
	raw, err := coherence.GetNamedCache[string, pof.RawValue](s, "pager")
	check(t, err)
	_, err = raw.Put(ctx, "null", encoded(t, nil))
	check(t, err)
	raw.Release()
	m, err := coherence.GetNamedCache[string, int32](s, "pager")
	check(t, err)
	defer m.Release()
	data := map[string]int32{"a": 2, "b": 2, "c": 2, "d": 3, "e": 4, "one": 1, "last": 43}
	check(t, m.PutAll(ctx, data))
	checkJavaPages(t, ctx, classes, jar, port)
	checkKeyNavigation(t, ctx, m)
	asc := coherence.OrderBy(extractors.Safe[int32](true))
	checkRanks(t, ctx, m, data, asc)
	checkTiedValues(t, ctx, m, asc)
	checkChangingPages(t, ctx, m, asc)
	checkScalarPages(t, ctx, s, []int16{-71, 42, 901})
	checkScalarPages(t, ctx, s, []bool{false, true})
	// Java compares UTF-16 code units, not UTF-8 or code points.
	checkScalarPages(t, ctx, s, []string{"a", "\U00010000", "\ue000"})
	t.Log("Extend numbered key, entry and value pages, forward, reverse, jump, ties and null verified")
}

func checkJavaPages(t *testing.T, ctx context.Context, classes, jar string, port uint16) {
	t.Helper()
	sep := string(os.PathListSeparator)
	output, err := exec.CommandContext(ctx, "java", "-Xmx192m", "-Djava.net.preferIPv4Stack=true", "-Dcoherence.localhost=127.0.0.1",
		"-Dcoherence.cacheconfig=page-client.xml", "-Dcoherence.pof.config=coherence-pof-config.xml",
		"-Dproof.port="+strconv.Itoa(int(port)), "-cp", classes+sep+"testdata/paging"+sep+jar, "sample.PageClient").CombinedOutput()
	if err != nil || !bytes.Contains(output, []byte("VERIFIED RemoteCache")) {
		t.Fatalf("Java Extend pager: %v\n%s", err, output)
	}
	t.Log("Java RemoteCache keys, filter cookie and both rank directions verified")
}

func checkKeyNavigation(t *testing.T, ctx context.Context, m coherence.NamedCache[string, int32]) {
	t.Helper()
	keys, err := coherence.NewKeyPager(m, nil, 2)
	check(t, err)
	if _, e := coherence.NewKeyPager(m, filters.InKeySet(filters.Always(), "one"), 2); e == nil {
		t.Fatal("accepted nested key restriction")
	}
	if _, e := coherence.NewKeyPager(m, nil, 1<<20+1); !errors.Is(e, coherence.ErrQueryLimit) {
		t.Fatalf("page bound: %v", e)
	}
	var all []string
	for range 5 {
		page, e := keys.Next(ctx)
		check(t, e)
		all = append(all, page...)
	}
	// A direct jump must work without an intervening scan.
	jump, e := coherence.NewKeyPager(m, nil, 2)
	check(t, e)
	for _, n := range []int{2, 1, 3, 0} {
		got, e := jump.Page(ctx, n)
		check(t, e)
		if len(all) != 8 || !slices.Equal(got, all[2*n:2*n+2]) {
			t.Fatalf("unordered jump %d got %v, original traversal %v", n, got, all)
		}
	}
	slices.Sort(all)
	if !slices.Equal(all, []string{"a", "b", "c", "d", "e", "last", "null", "one"}) {
		t.Fatal(all)
	}
	if page, e := keys.Previous(ctx); e != nil || len(page) != 2 {
		t.Fatalf("previous keys %v %v", page, e)
	}
	if page, e := keys.Page(ctx, 0); e != nil || len(page) != 2 {
		t.Fatalf("restart %v %v", page, e)
	}
}

func checkRanks(t *testing.T, ctx context.Context, m coherence.NamedCache[string, int32], data map[string]int32, asc coherence.QueryOrder) {
	t.Helper()
	desc := coherence.OrderBy(extractors.Inverse[int32]())
	for i, order := range []coherence.QueryOrder{asc, desc} {
		p, e := coherence.NewEntryPager(m, nil, 3, order)
		check(t, e)
		if _, e := p.Page(ctx, 1<<20/3); !errors.Is(e, coherence.ErrQueryLimit) {
			t.Fatalf("ordered prefix: %v", e)
		}
		want := []int32{-1, 1, 2, 2, 2, 3, 4, 43}
		if i == 1 {
			slices.Reverse(want)
		}
		for _, n := range []int{0, 1, 2, 3, 2, 0, 2} {
			page, e := p.Page(ctx, n)
			check(t, e)
			got := pageRanks(t, page, data)
			if !slices.Equal(got, want[min(n*3, 8):min(n*3+3, 8)]) {
				t.Fatalf("order %d, page %d: %v", i, n, got)
			}
		}
	}
}

func pageRanks(t *testing.T, page []coherence.Entry[string, *int32], data map[string]int32) []int32 {
	t.Helper()
	var got []int32
	for _, entry := range page {
		if entry.Key == "null" && entry.Value == nil {
			got = append(got, -1)
			continue
		}
		if v, ok := data[entry.Key]; !ok || entry.Value == nil || v != *entry.Value {
			t.Fatalf("key/value mismatch: %+v", entry)
		}
		got = append(got, *entry.Value)
	}
	return got
}

func checkTiedValues(t *testing.T, ctx context.Context, m coherence.NamedCache[string, int32], asc coherence.QueryOrder) {
	t.Helper()
	tied := filters.Equal(extractors.Identity[int32](), int32(2))
	p, e := coherence.NewValuePager(m, tied, 4, asc)
	check(t, e)
	values, e := p.Next(ctx)
	check(t, e)
	if len(values) != 3 {
		t.Fatalf("tied page %v", values)
	}
	for _, v := range values {
		if v == nil || *v != 2 {
			t.Fatal("incorrect tie")
		}
	}
	if _, e = coherence.NewValuePager(m, nil, 2, coherence.OrderBy(extractors.Safe[int32](false))); !errors.Is(e, coherence.ErrUnsupportedOperation) {
		t.Fatalf("nulls-last: %v", e)
	}
}

func checkChangingPages(t *testing.T, ctx context.Context, m coherence.NamedCache[string, int32], asc coherence.QueryOrder) {
	t.Helper()
	// Numbered queries run again. Removing a preceding rank skips a
	// value. Restoring it before the next request repeats a rank.
	changed, err := coherence.NewValuePager(m, filters.Greater(extractors.Identity[int32](), int32(0)), 2, asc)
	check(t, err)
	verify := func(want ...int32) {
		t.Helper()
		page, err := changed.Next(ctx)
		check(t, err)
		if len(page) != len(want) {
			t.Fatalf("changed page %v, want %v", page, want)
		}
		for i, v := range page {
			if v == nil || *v != want[i] {
				t.Fatalf("changed rank %d, want %v", i, want)
			}
		}
	}
	verify(1, 2)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if rows, e := changed.Next(canceled); !errors.Is(e, context.Canceled) || rows != nil {
		t.Fatalf("cancelled page: %v %v", rows, e)
	}
	_, err = m.Remove(ctx, "one")
	check(t, err)
	verify(2, 3)
	_, err = m.Put(ctx, "one", 1)
	check(t, err)
	verify(3, 4)
	check(t, m.Truncate(ctx))
	if rows, e := changed.Next(ctx); e == nil || rows != nil {
		t.Fatalf("continued after truncate: %v %v", rows, e)
	}
	if rows, e := changed.Page(ctx, 0); e != nil || len(rows) != 0 {
		t.Fatalf("restart after truncate: %v %v", rows, e)
	}
	m.Release()
	if _, e := changed.Next(ctx); !errors.Is(e, coherence.ErrReleased) {
		t.Fatalf("released pager: %v", e)
	}
}

func checkScalarPages[V comparable](t *testing.T, ctx context.Context, s *coherence.Session, values []V) {
	t.Helper()
	m, err := coherence.GetNamedCache[string, V](s, "pager")
	check(t, err)
	defer m.Release()
	for i, v := range values {
		_, err = m.Put(ctx, strconv.Itoa(i), v)
		check(t, err)
	}
	for _, reverse := range []bool{false, true} {
		order := coherence.OrderBy(extractors.Safe[V](true))
		if reverse {
			order = coherence.OrderBy(extractors.Inverse[V]())
		}
		p, err := coherence.NewValuePager(m, nil, 1, order)
		check(t, err)
		for i := range values {
			page, err := p.Next(ctx)
			check(t, err)
			index := i
			if reverse {
				index = len(values) - 1 - i
			}
			if len(page) != 1 || page[0] == nil || *page[0] != values[index] {
				t.Fatalf("order %v reverse %t page %d: %v", values, reverse, i, page)
			}
		}
	}
	check(t, m.Clear(ctx))
}
