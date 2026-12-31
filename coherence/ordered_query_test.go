/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
)

type orderedQueryPeer struct {
	pb.NamedCacheServiceClient
	rows     []*pb.Entry
	terminal error
	calls    int
}

func (p *orderedQueryPeer) EntrySet(context.Context, *pb.EntrySetRequest, ...grpc.CallOption) (pb.NamedCacheService_EntrySetClient, error) {
	p.calls++
	return &extractionRows[pb.Entry]{rows: p.rows, terminal: p.terminal}, nil
}

func TestOrderedQuery(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil)
	m, err := GetNamedMap[string, string](s, "sorted")
	if err != nil {
		t.Fatal(err)
	}
	peer := new(orderedQueryPeer)
	m.getBaseClient().client = peer
	limit := QueryLimits{MaxRows: 4}
	for _, pair := range [][2]string{
		{`"b"`, `"\ue000"`}, {`"c"`, `"\ud800\udc00"`}, {`"0"`, "null"}, {`"a"`, `"\ue000"`},
	} {
		r := &pb.Entry{Key: []byte("\x15" + pair[0]), Value: []byte("\x15" + pair[1])}
		limit.MaxBytes += len(r.Key) + len(r.Value)
		peer.rows = append(peer.rows, r)
	}
	for _, invalid := range []QueryLimits{{MaxRows: 1}, {MaxBytes: 1}, {-1, 1}, {1, -1}} {
		if rows, e := QueryEntriesOrdered(t.Context(), m, nil, invalid, nil); e == nil || rows != nil {
			t.Fatalf("limits %v: %v %v", invalid, rows, e)
		}
	}
	if _, e := QueryEntriesBy(t.Context(), m, nil, limit, extractors.Identity[int32](), true); e == nil || peer.calls != 0 {
		t.Fatalf("invalid inputs reached server %d: %v", peer.calls, e)
	}
	calls := 0
	type row = Entry[string, *string]
	compare := func(a, b row) int { calls++; return 0 }
	for _, bound := range []QueryLimits{{3, limit.MaxBytes}, {4, limit.MaxBytes - 1}} {
		if rows, e := QueryEntriesOrdered(t.Context(), m, nil, bound, compare); !errors.Is(e, ErrQueryLimit) || rows != nil || calls != 0 {
			t.Fatalf("limit %v: %v %v (%d comparisons)", bound, rows, e, calls)
		}
	}
	peer.terminal = errors.New("query incomplete")
	if rows, e := QueryEntriesOrdered(t.Context(), m, nil, limit, compare); !errors.Is(e, peer.terminal) || rows != nil || calls != 0 {
		t.Fatalf("terminal error: %v %v (%d comparisons)", rows, e, calls)
	}
	peer.terminal = nil
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if rows, e := QueryEntriesOrdered(ctx, m, nil, limit, func(a, b row) int { cancel(); return 0 }); !errors.Is(e, context.Canceled) || rows != nil {
		t.Fatalf("cancellation: %v %v", rows, e)
	}
	for asc, want := range map[bool]string{true: "0cab", false: "abc0"} {
		rows, e := QueryEntriesBy(t.Context(), m, nil, limit, extractors.Identity[string](), asc)
		var got string
		for _, r := range rows {
			got += r.Key
		}
		if e != nil || got != want {
			t.Fatalf("ascending=%v: %q want %q, err=%v", asc, got, want, e)
		}
	}
	// Equal comparisons use the received key bytes. The leading escape for
	// z sorts before a on the wire, but a decode and re-encode would lose it.
	peer.rows = []*pb.Entry{{Key: []byte("\x15\"a\""), Value: []byte("\x15null")}, {Key: []byte("\x15\"\\u007a\""), Value: []byte("\x15null")}}
	rows, e := QueryEntriesOrdered(t.Context(), m, nil, limit, compare)
	if e != nil || len(rows) != 2 || rows[0].Key != "z" || rows[1].Key != "a" || calls == 0 {
		t.Fatalf("serialized ties: %v %v", rows, e)
	}
}
