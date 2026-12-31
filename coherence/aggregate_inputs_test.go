/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"fmt"
	"testing"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	f "github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type aggregateTrap struct {
	pb.NamedCacheServiceClient
	calls int
}

func (r *aggregateTrap) Aggregate(context.Context, *pb.AggregateRequest, ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	r.calls++
	return nil, fmt.Errorf("unexpected RPC")
}

func TestAggregateInputs(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		t.Run(format, func(t *testing.T) {
			s, _ := scriptedSession(t, "v0", false, nil, WithFormat(format))
			if format == "pof" {
				s.pofCodec = pof.NewCodec(nil)
			}
			m, err := GetNamedMap[string, int32](s, "inputs")
			if err != nil {
				t.Fatal(err)
			}
			trap := &aggregateTrap{}
			m.getBaseClient().client = trap
			id := e.Identity[int32]()
			var nilField *e.PofExtractor[int32]
			var nilChild *struct{ a.Aggregator[int64] }
			if _, err = Aggregate[string, int32, int64](t.Context(), m, nil); err == nil {
				t.Fatal("accepted nil root")
			}
			for _, op := range []a.Aggregator[[]any]{
				a.Composite(), a.Composite(nil), a.Composite(a.Count(), f.Always()),
				a.Composite(a.Priority(-2, 0, 0, a.Count())), a.Composite(a.Priority(0, -2, 0, a.Count())),
				a.Composite(a.Priority(0, 0, 3, a.Count())), a.Composite(a.Priority[int64](0, 0, 0, nil)),
				a.Composite(a.Priority[int64](0, 0, 0, nilChild)),
				a.Composite(a.Average[int32](nil)), a.Composite(a.Min[int32](nil)),
				a.Composite(a.Max[int32](nilField)), a.Composite(a.Sum[int32](nil)),
				a.Composite(a.Distinct[int32](nil)), a.Composite(a.Reducer[string](nil)),
				a.Composite(a.Reduce[string, int32](nil)), a.Composite(a.GroupBy[int32, int64](id, nil)),
				a.Composite(a.GroupBy[int32, int64](nilField, a.Count())), a.Composite(a.GroupByMulti[int64](nilChild, id, id)),
				a.Composite(a.GroupBy(id, a.Composite(7))), a.Priority(0, 0, 0, a.Composite(nil)),
				a.Composite(a.TopValues[int32](nilField, 2)), a.Composite(a.Min(e.Extract[int32]("child..n"))),
				a.Composite(a.Min(e.Extract[int32]("child. .n"))), a.Composite(a.Reducer[string](e.Multi("a,,b"))),
			} {
				if got, err := Aggregate(t.Context(), m, op); err == nil || got != nil || trap.calls != 0 {
					t.Fatalf("accepted %#v or reached RPC %d times: %v", op, trap.calls, err)
				}
			}
			if _, err = s.serializeControl(a.Priority(-1, 0, 2, a.Composite(a.Min(id), a.GroupBy(id, a.Count())))); err != nil {
				t.Fatal(err)
			}
		})
	}
}
