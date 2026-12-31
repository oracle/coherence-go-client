/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"testing"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type recorderReplies struct {
	pb.NamedCacheServiceClient
	calls int
	data  string
}

func (r *recorderReplies) Aggregate(context.Context, *pb.AggregateRequest, ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	r.calls++
	return wrapperspb.Bytes(append([]byte{0x15}, r.data...)), nil
}

func TestRecorderValidation(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		t.Run(format, func(t *testing.T) {
			s, _ := scriptedSession(t, "v0", false, nil, WithFormat(format))
			if format == "pof" {
				s.pofCodec = pof.NewCodec(nil)
			}
			m, err := GetNamedMap[string, int32](s, "recorder")
			if err != nil {
				t.Fatal(err)
			}
			rpc := &recorderReplies{}
			m.getBaseClient().client = rpc
			id := e.Identity[int32]()
			ctx := t.Context()
			for _, bad := range []a.Aggregator[pof.QueryRecord]{a.Record(""), a.Record("INVALID"), a.Record(a.Trace, a.Trace), a.Priority(0, 0, 0, a.Record())} {
				if _, err = Aggregate(ctx, m, bad); err == nil {
					t.Fatal("accepted invalid recorder")
				}
			}
			if _, err = Aggregate(ctx, m, a.QueryRecorder("OTHER")); err == nil {
				t.Fatal("accepted invalid legacy mode")
			}
			if _, err = Aggregate(ctx, m, a.Composite(a.Count(), a.GroupBy(id, a.Record()))); err == nil {
				t.Fatal("accepted nested recorder")
			}
			if _, err = Aggregate(ctx, m, a.GroupByMulti(a.QueryRecorder(a.Trace), id, id)); err == nil {
				t.Fatal("accepted grouped recorder")
			}
			for _, keys := range [][]string{nil, {}, {"a"}} {
				if _, err = AggregateKeys(ctx, m, keys, a.Record()); err == nil {
					t.Fatal("accepted explicit keys")
				}
			}
			if _, err = AggregateFilter(ctx, m, &viewPredicate{selectedKeys: encodedKeySet{}}, a.Record()); err == nil {
				t.Fatal("accepted view key selection")
			}
			if rpc.calls != 0 {
				t.Fatalf("sent %d invalid requests", rpc.calls)
			}
			if format == "json" {
				checkJSONPlan(t, m, rpc)
			}
		})
	}
}

func checkJSONPlan(t *testing.T, m NamedMap[string, int32], rpc *recorderReplies) {
	t.Helper()
	const start = `{"type":{"enum":"TRACE"},"results":[`
	const one = `{"partitionSet":{"partitionCount":1,"bits":[1]}}`
	const good = start + `{"partitionSet":{"partitionCount":64,"bits":[-9223372036854775807]},"steps":[]}]} `
	ctx := t.Context()
	for _, bad := range []string{
		"null", `{"type":{"enum":"EXPLAIN"},"results":[]}`, `{"type":{"enum":"TRACE"}}`, `{"type":{"enum":"TRACE"},"results":null}`,
		start + "null]}", start + one + "," + one + "]}",
		start + one + `,{"partitionSet":{"partitionCount":2,"bits":[2]}}]}`,
		start + `{"partitionSet":{"partitionCount":0,"bits":[]}}]}`,
		start + `{"partitionSet":{"partitionCount":65,"bits":[1]}}]}`,
		start + `{"partitionSet":{"partitionCount":1,"bits":[2]}}]}`,
		start + `{"partitionSet":{"partitionCount":1,"bits":[null]}}]}`,
		start + `{"partitionSet":{"partitionCount":1,"bits":[1,0]}}]}`,
	} {
		rpc.data = bad
		if r, err := Aggregate(ctx, m, a.Record(a.Trace)); err == nil || r != nil {
			t.Fatalf("accepted invalid typed plan %s", bad)
		}
		if r, err := Aggregate(ctx, m, a.QueryRecorder(a.Trace)); err == nil || r != nil {
			t.Fatalf("accepted invalid map %s", bad)
		}
	}
	rpc.data = start + "]}"
	if r, err := Aggregate(ctx, m, a.Record(a.Trace)); err != nil || r == nil || len(r.Results) != 0 {
		t.Fatalf("empty: %v %v", r, err)
	}
	rpc.data = good
	r, err := Aggregate(ctx, m, a.Record(a.Trace))
	if err != nil || r == nil || len(r.Results) != 1 || r.Results[0].PartitionSet.Bits[0] != int64(-1<<63+1) {
		t.Fatalf("typed: %v %v", r, err)
	}
	old, err := Aggregate(ctx, m, a.QueryRecorder(a.Trace))
	if err != nil || old == nil {
		t.Fatalf("map: %v", err)
	}
	part := (*old)["results"].([]any)[0].(map[string]any)
	if part["partitionSet"].(map[string]any)["bits"].([]any)[0] != int64(-1<<63+1) {
		t.Fatal("lost a partition bit")
	}
}
