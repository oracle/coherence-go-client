/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const encodedQueryKeys = `{"@class":"util.filter.InKeySetFilter","filter":{"@class":"filter.AlwaysFilter"},"keys":["a"]}`

func TestFinalJSONQueryContexts(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil)
	m, err := GetNamedMap[string, int32](s, "contexts")
	if err != nil {
		t.Fatal(err)
	}
	for _, data := range []string{
		encodedQueryKeys,
		`{"@class":"filter.KeyAssociatedFilter","filter":{"@class":"filter.AlwaysFilter"},"hostKey":false}`,
		`{"@class":"filter.PartitionedFilter","filter":{"@class":"filter.AlwaysFilter"},"partitions":{"@class":"net.partition.PartitionSet","bits":[0],"partitionCount":1,"markedCount":0,"tailMask":1}}`,
		`{"@class":"filter.LimitFilter","filter":{"@class":"filter.AlwaysFilter"},"pageSize":2,"page":0}`,
	} {
		guard := encodedGuard{data: data}
		if _, _, err := s.encodeQueryControl(guard); err != nil {
			t.Fatalf("valid query %s: %v", data, err)
		}
		for _, op := range []any{guard, filters.Not(guard), filters.All(filters.Always(), guard),
			filters.Priority(0, 0, 0, guard), filters.NewEventFilterFromFilter(guard),
			processors.ConditionalPut(guard, 0), processors.ConditionalRemove(guard),
			processors.Priority(0, 0, 0, processors.Nop().When(guard)),
			aggregators.GroupByWhen(extractors.Identity[int32](), aggregators.Count(), guard),
		} {
			if _, err := s.serializeControl(op); err == nil {
				t.Fatalf("accepted selector in %T", op)
			}
		}
		if _, err := m.getBaseClient().newListenerGroup(nil, nil, guard); err == nil {
			t.Fatal("accepted selector in listener payload predicate")
		}
		// The selector is hidden inside an extractor, then inside an ordering.
		cmp := `{"@class":"comparator.ExtractorComparator","extractor":{"@class":"extractor.ConditionalExtractor","filter":` + data + `,"extractor":{"@class":"extractor.IdentityExtractor"}}}`
		if _, err := s.encodeControlAs(encodedGuard{data: cmp}, "comparator"); err == nil {
			t.Fatal("accepted selector in comparator predicate")
		}
	}
}

type queryScopeTrap struct {
	pb.NamedCacheServiceClient
	calls int
}

func (p *queryScopeTrap) Aggregate(context.Context, *pb.AggregateRequest, ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	p.calls++
	return nil, errors.New("unexpected aggregate")
}

func (p *queryScopeTrap) InvokeAll(context.Context, *pb.InvokeAllRequest, ...grpc.CallOption) (pb.NamedCacheService_InvokeAllClient, error) {
	p.calls++
	return nil, errors.New("unexpected invocation")
}

func TestFinalJSONQueryOperationScope(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := scriptedSession(t, protocol, false, nil)
			m, err := GetNamedMap[string, int32](s, "operation-scope")
			if err != nil {
				t.Fatal(err)
			}
			trap := new(queryScopeTrap)
			if protocol == "v0" {
				m.getBaseClient().client = trap
			}
			marshals := 0
			guard := encodedGuard{data: encodedQueryKeys, calls: &marshals}
			for _, operation := range []func() error{
				func() error { _, err := AggregateFilter(t.Context(), m, guard, aggregators.Count()); return err },
				func() error {
					for row := range InvokeAllFilter[string, int32, bool](t.Context(), m, guard, processors.Nop()) {
						if row.Err != nil {
							return row.Err
						}
					}
					return nil
				},
			} {
				before := marshals
				done := runListenerOp(operation)
				select {
				case err := <-done:
					if err == nil || !strings.Contains(err.Error(), "top-level query") || trap.calls != 0 || marshals != before+1 {
						t.Fatalf("error %v, RPCs %d, encodings %d", err, trap.calls, marshals-before)
					}
				case call := <-calls:
					call.send(t, "reject")
					_ = receiveListener(t, done)
					t.Fatalf("dispatched %s", call.request)
				case <-time.After(3 * time.Second):
					t.Fatal("local selector validation did not complete")
				}
			}
		})
	}
}

func TestFinalJSONQueryOwnsSelection(t *testing.T) {
	s, calls := scriptedSession(t, "v1", false, nil)
	m, err := GetNamedMap[string, int32](s, "frozen-selector")
	if err != nil {
		t.Fatal(err)
	}
	marshals := 0
	guard := &encodedGuard{data: encodedQueryKeys, calls: &marshals}
	values := 0
	done := runListenerOp(func() error {
		for _, err := range StreamValues(t.Context(), m, guard) {
			if err != nil {
				return err
			}
			values++
		}
		return nil
	})
	call := receiveListener(t, calls)
	var query pb1.QueryRequest
	if err := call.payload.UnmarshalTo(&query); err != nil || call.request != pb1.NamedCacheRequestType_QueryEntries ||
		!bytes.Equal(query.Filter, []byte("\x15"+encodedQueryKeys)) {
		t.Fatalf("query %s %v: %v", call.request, query.Filter, err)
	}
	guard.data = strings.ReplaceAll(encodedQueryKeys, `"a"`, `"b"`)
	if err := call.row([]byte("\x15\"a\""), []byte("\x15null")); err != nil {
		t.Fatal(err)
	}
	// Malformed value bytes must not be decoded before the unexpected key.
	if err := call.row([]byte("\x15\"b\""), []byte("invalid")); err != nil {
		t.Fatal(err)
	}
	call.send(t, "ack")
	if err := receiveListener(t, done); !errors.Is(err, ErrInvalidJSONKey) || values != 1 || marshals != 1 {
		t.Fatalf("rows %d, encodings %d: %v", values, marshals, err)
	}
}

func TestFinalJSONPartitionQuery(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil)
	m, err := GetNamedMap[string, int32](s, "partition-query")
	if err != nil {
		t.Fatal(err)
	}
	peer := &queryMembershipPeer{rows: []*pb.Entry{
		{Key: []byte("\x15\"a\""), Value: []byte("\x15null")},
		{Key: []byte("\x15\"a\""), Value: []byte("\x15null")},
		{Key: []byte("\x15\"b\""), Value: []byte("\x15null")},
	}}
	m.getBaseClient().client = peer
	for _, guard := range []filters.Filter{
		encodedGuard{data: `{"@class":"filter.KeyAssociatedFilter","filter":{"@class":"filter.AlwaysFilter"},"hostKey":0}`},
		encodedGuard{data: `{"@class":"filter.PartitionedFilter","filter":{"@class":"filter.AlwaysFilter"},"partitions":{"@class":"net.partition.PartitionSet","bits":[1],"partitionCount":1,"markedCount":1,"tailMask":1}}`},
	} {
		count := 0
		for value, err := range StreamValues(t.Context(), m, guard) {
			if err != nil || value != nil {
				t.Fatalf("value %v: %v", value, err)
			}
			count++
		}
		if count != 2 {
			t.Fatalf("partition query returned %d rows", count)
		}
	}
	if peer.calls != 2 {
		t.Fatalf("queried %d times", peer.calls)
	}
}

func TestViewAggregateQueryScope(t *testing.T) {
	c, calls := viewBulkFixture(t)
	done := runListenerOp(func() error {
		_, err := AggregateViewKeys(t.Context(), c, []string{"a"}, aggregators.Count())
		return err
	})
	call := receiveListener(t, calls)
	var request pb1.ExecuteRequest
	if err := call.payload.UnmarshalTo(&request); err != nil || call.request != pb1.NamedCacheRequestType_Aggregate {
		t.Fatalf("request %s: %v", call.request, err)
	}
	if !bytes.Contains(request.Keys.GetFilter(), []byte(`filter.InKeySetFilter`)) {
		t.Fatalf("missing frozen restriction: %s", request.Keys.GetFilter())
	}
	call.send(t, "reject")
	if err := receiveListener(t, done); err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("expected server rejection after valid private scope: %v", err)
	}
}
