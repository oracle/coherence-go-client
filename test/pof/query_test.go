/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var errRejectedQuery = errors.New("rejected after rows")

type scriptedQuery struct {
	reject        bool
	associated    bool
	rows          int
	badRow        int
	badKey        int
	key           string
	keys          int
	interrupt     bool
	waitForCancel chan struct{}
}

func (p *restartProxy) nextQuery(ctx context.Context, data []byte, send func([]byte, []byte) error) error {
	var plan scriptedQuery
	select {
	case plan = <-p.queries:
	default:
		return errors.New("unexpected entry query")
	}
	var filter struct {
		Class   string `json:"@class"`
		Keys    []string
		HostKey any
		Filter  map[string]any
	}
	if len(data) == 0 || data[0] != 21 || json.Unmarshal(data[1:], &filter) != nil {
		return fmt.Errorf("bad filter %q", data)
	}
	if plan.associated {
		if filter.Class != "util.filter.KeyAssociatedFilter" || filter.Filter["@class"] != "util.filter.GreaterFilter" || filter.HostKey != false {
			return fmt.Errorf("bad association %s", data)
		}
	} else if plan.keys > 0 {
		if len(filter.Keys) != plan.keys || filter.Class != "util.filter.InKeySetFilter" || filter.Filter["@class"] != "util.filter.GreaterFilter" {
			return fmt.Errorf("bad restriction %s", data)
		}
	} else if filter.Class != "util.filter.GreaterFilter" {
		return fmt.Errorf("expected full scan: %s", data)
	}
	if plan.waitForCancel != nil {
		// A failed Send can observe cancellation before the burst completes.
		defer func() { <-ctx.Done(); close(plan.waitForCancel) }()
	}
	for i := 1; i <= plan.rows; i++ {
		key := plan.key
		if key == "" {
			key = fmt.Sprintf("%q", fmt.Sprint(i))
		}
		v := []byte("\x1512")
		if plan.badRow == i {
			v = []byte("malformed")
		}
		if plan.badKey == i {
			key = "invalid-json"
		}
		if err := send([]byte("\x15"+key), v); err != nil {
			return err
		}
	}

	if plan.reject {
		return errRejectedQuery
	}
	if plan.interrupt {
		return errors.New("transport interrupted")
	}
	return nil
}

func (p *restartProxy) EntrySet(req *v0.EntrySetRequest, stream v0.NamedCacheService_EntrySetServer) error {
	if len(req.Comparator) > 0 {
		return p.checkControl(req.Comparator)
	}
	return p.nextQuery(stream.Context(), req.Filter, func(k, v []byte) error { return stream.Send(&v0.Entry{Key: k, Value: v}) })
}

func (p *restartProxy) Values(req *v0.ValuesRequest, stream v0.NamedCacheService_ValuesServer) error {
	if len(req.Comparator) > 0 {
		return p.checkControl(req.Comparator)
	}
	return p.nextQuery(stream.Context(), req.Filter, func(_, v []byte) error { return stream.Send(wrapperspb.Bytes(v)) })
}

func (p *restartProxy) queryV1(stream v1.ProxyService_SubChannelServer, id int64, op *v1.NamedCacheRequest) error {
	var request v1.QueryRequest
	if err := op.Message.UnmarshalTo(&request); err != nil {
		return err
	}
	if len(request.Comparator) > 0 {
		return p.checkControl(request.Comparator)
	}
	if op.Type == v1.NamedCacheRequestType_QueryKeys && len(p.controls) > 0 {
		return p.checkControl(request.Filter)
	}
	return p.nextQuery(stream.Context(), request.Filter, func(k, v []byte) error {
		var message *anypb.Any
		var err error
		switch op.Type {
		case v1.NamedCacheRequestType_QueryKeys:
			message, err = anypb.New(wrapperspb.Bytes(k))
		case v1.NamedCacheRequestType_QueryValues:
			message, err = anypb.New(wrapperspb.Bytes(v))
		default:
			message, err = anypb.New(&v1.BinaryKeyAndValue{Key: k, Value: v})
		}
		if err != nil {
			return err
		}
		return sendCacheResponse(stream, id, &v1.NamedCacheResponse{CacheId: op.GetCacheId(), Message: message})
	})
}

type badComparator struct{ Invalid chan int }

func (badComparator) Compare(any, any) (int, error) { return 0, nil }

func TestFilteredStream(t *testing.T) {
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprint("v", protocol), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			addr, _, p := startProxy(t, "127.0.0.1:0", protocol, 0)
			s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithScope("json"))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			m, err := coherence.GetNamedMap[string, int32](s, "query")
			if err != nil {
				t.Fatal(err)
			}

			for _, query := range []func() <-chan *coherence.StreamedEntry[string, int32]{
				func() <-chan *coherence.StreamedEntry[string, int32] {
					return m.EntrySetFilter(ctx, aboveTen().AssociatedWith(make(chan int)))
				},
				func() <-chan *coherence.StreamedEntry[string, int32] {
					return m.EntrySetFilter(ctx, filters.Not(aboveTen().AssociatedWith("anchor")))
				},
				func() <-chan *coherence.StreamedEntry[string, int32] {
					return coherence.EntrySetFilterWithComparator(ctx, m, aboveTen(), badComparator{})
				},
			} {
				result := make(chan (<-chan *coherence.StreamedEntry[string, int32]), 1)
				go func() { result <- query() }()
				select {
				case ch := <-result:
					if row := <-ch; row == nil || row.Err == nil {
						t.Fatal("missing serialization error")
					}
					if _, more := <-ch; more {
						t.Fatal("error stream not closed")
					}
				case <-ctx.Done():
					t.Fatal("blocked returning serialization error")
				}
			}
			if _, err := coherence.ReconcileEntries(ctx, m, filters.NewEventFilterFromMask(filters.MaskAll), []string{"1"}); err == nil {
				t.Fatal("accepted event predicate")
			}
			if err := m.AddFilterListener(ctx, coherence.NewMapListener[string, int32](), filters.InKeySet(aboveTen(), "1")); err == nil {
				t.Fatal("accepted query-only listener")
			}
			// Only v0 associated queries suppress repeated keys. A subsequent
			// terminal error must remain observable after the accepted rows.
			for _, associated := range []bool{false, true} {
				predicate := aboveTen()
				want := 2
				if associated {
					predicate = predicate.AssociatedWith(false)
					if protocol == 0 {
						want = 1
					}
				}
				p.queries <- scriptedQuery{rows: 2, key: `"1"`, associated: associated, reject: true}
				var terminal error
				var count int
				for v, err := range coherence.StreamValues(ctx, m, predicate) {
					if terminal != nil {
						t.Fatal("row after terminal error")
					}
					if err != nil {
						terminal = err
						continue
					}
					if v == nil || *v != 12 {
						t.Fatalf("bad value %v", v)
					}
					count++
				}
				if count != want || terminal == nil || !strings.Contains(terminal.Error(), errRejectedQuery.Error()) {
					t.Fatalf("associated=%v: got %d rows and %v, want %d before rejection", associated, count, terminal, want)
				}
			}

			// The consumer stops reading after one row. A response burst is
			// already in flight when it cancels. Begin another query *before*
			// draining the first to prove the shared receiver made progress.
			plan := scriptedQuery{rows: 64}
			if protocol == 0 {
				plan.waitForCancel = make(chan struct{})
			}
			p.queries <- plan
			child, stop := context.WithCancel(ctx)
			rows := m.EntrySetFilter(child, aboveTen())
			first := <-rows
			stop()
			if first == nil || first.Err != nil || first.Key != "1" {
				t.Fatalf("first row %v", first)
			}
			if plan.waitForCancel != nil {
				select {
				case <-plan.waitForCancel:
				case <-ctx.Done():
					t.Fatal("v0 RPC not canceled")
				}
			}
			p.queries <- scriptedQuery{rows: 1, keys: 1}
			got, err := coherence.ReconcileEntries(ctx, m, aboveTen(), []string{"1", "1"})
			if err != nil || !maps.Equal(got, map[string]int32{"1": 12}) {
				t.Fatalf("after cancellation: %v %v", got, err)
			}
			var last error
			for e := range rows {
				last = e.Err
			}
			if !errors.Is(last, context.Canceled) {
				t.Fatalf("cancel result: %v", last)
			}

			// Leave a row pending until the deadline. The result must close
			// with an observable error even when there is no active reader.
			p.queries <- scriptedQuery{rows: 32}
			bounded, expire := context.WithTimeout(ctx, 100*time.Millisecond)
			pending := m.EntrySetFilter(bounded, aboveTen())
			<-bounded.Done()
			expire()
			last = nil
			for e := range pending {
				last = e.Err
			}
			if !errors.Is(last, context.DeadlineExceeded) {
				t.Fatalf("deadline result: %v", last)
			}

			// Earlier successful batches must not survive a later decode error.
			keys := make([]string, 257)
			for i := range keys {
				keys[i] = fmt.Sprint(i + 1)
			}
			p.queries <- scriptedQuery{rows: 1, keys: 256}
			p.queries <- scriptedQuery{rows: 32, keys: 1, key: "\"257\"", badRow: 1}
			if got, err := coherence.ReconcileEntries(ctx, m, aboveTen(), keys); err == nil || got != nil {
				t.Fatalf("partial repair: %v %v", got, err)
			}

			// A key from the first chunk is invalid in the second even if
			// the first chunk omitted it. A row may appear at most once.
			for _, second := range []scriptedQuery{
				{rows: 1, keys: 1, key: `"2"`},
				{rows: 2, keys: 1, key: `"257"`},
				{rows: 1, keys: 1, key: `"257"`, reject: true},
			} {
				p.queries <- scriptedQuery{rows: 1, keys: 256}
				p.queries <- second
				if got, err := coherence.ReconcileEntries(ctx, m, aboveTen(), keys); err == nil || got != nil {
					t.Fatalf("accepted invalid second chunk %+v: %v %v", second, got, err)
				}
			}

			// Non-scalar JSON keys cannot be safely converted by a key-set
			// filter. Scan the original predicate and retain requested rows only.
			type record struct{ ID int }
			other, err := coherence.GetNamedCache[record, int32](s, "other")
			if err != nil {
				t.Fatal(err)
			}
			p.queries <- scriptedQuery{rows: 1, key: "{\"ID\":1}"}
			repaired, err := coherence.ReconcileEntries(ctx, other, aboveTen(), []record{{ID: 1}, {ID: 2}})
			if err != nil || !maps.Equal(repaired, map[record]int32{{ID: 1}: 12}) {
				t.Fatalf("fallback: %v %v", repaired, err)
			}

			p.queries <- scriptedQuery{rows: 1, keys: 2, interrupt: true}
			if got, err := coherence.ReconcileEntries(ctx, m, aboveTen(), keys[:2]); err == nil || got != nil || ctx.Err() != nil {
				t.Fatalf("interruption: %v %v ctx=%v", got, err, ctx.Err())
			}
		})
	}
}
