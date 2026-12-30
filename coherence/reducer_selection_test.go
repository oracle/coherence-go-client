/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type scriptedReduction struct {
	pb.NamedCacheServiceClient
	expect, answer []byte
}

func (r *scriptedReduction) Aggregate(ctx context.Context, req *pb.AggregateRequest, _ ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	if r.expect != nil && (len(req.Keys) != 1 || !bytes.Equal(req.Keys[0], r.expect)) {
		return nil, fmt.Errorf("wrong request keys: %x", req.Keys)
	}
	return wrapperspb.Bytes(r.answer), nil
}
func TestReducerSelection(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		t.Run(format, func(t *testing.T) {

			ctx := t.Context()
			s, _ := scriptedSession(t, "v0", false, nil, WithFormat(format))
			if format == "pof" {
				s.pofCodec = pof.NewCodec(nil)
			}
			m, err := GetNamedMap[string, int32](s, "selected")
			if err != nil {
				t.Fatal(err)
			}
			rpc := &scriptedReduction{}
			bc := m.getBaseClient()
			bc.client = rpc
			rpc.expect, err = bc.keySerializer.Serialize("a")
			if err != nil {
				t.Fatal(err)
			}
			id := e.Identity[int32]()
			reduce := a.Reduce[string](id)
			wrapped := a.Priority(0, 0, 0, reduce)
			check := func(want int) func(*a.AggregationResult[string, int32], error) {
				return func(r *a.AggregationResult[string, int32], err error) {
					t.Helper()
					if err != nil || r == nil || len(r.Entries) != want {
						t.Fatalf("reply %x: %v %v", rpc.answer, r, err)
					}
				}
			}
			answer := func(keys string) {
				frame := []byte{0x15, 0x5b, byte(len(keys))}
				jsonRows := ""
				for i, k := range keys {
					if i > 0 {
						jsonRows += ","
					}
					jsonRows += fmt.Sprintf(`{"key":"%c","value":42}`, k)
					frame = append(frame, 0x4e, 1, byte(k), 0x41, 42)
				}
				if format == "json" {
					frame = []byte("\x15" + `{"entries":[` + jsonRows + "]}")
				}
				rpc.answer = frame
			}
			for _, k := range []string{"b", "ab", "aa"} {
				answer(k)
				bad, err := AggregateKeys(ctx, m, []string{"a"}, wrapped)
				if err == nil || bad != nil {
					t.Fatalf("accepted invalid reply %x: %v %v", rpc.answer, bad, err)
				}
			}
			for _, key := range []string{"", "a"} {
				answer(key)
				if format == "json" && key != "" {
					rpc.answer = bytes.Replace(rpc.answer, []byte(`"a"`), []byte(`"\u0061"`), 1)
				}
				check(len(key))(AggregateKeys(ctx, m, []string{"a"}, wrapped))
			}
			// Group labels aren't cache keys. Only the nested reducer may
			// return "a", and may do so once across all the groups.
			nested := a.Composite(a.GroupBy(id, wrapped))
			for _, key := range []string{"a", "b", "aa"} {
				groups := pof.Map{}
				rows := ""
				for i, k := range key {
					groups = append(groups, pof.MapEntry{Key: int32(7 + i), Value: pof.Map{{Key: string(k), Value: int32(42)}}})
					if i > 0 {
						rows += ","
					}
					rows += fmt.Sprintf(`{"key":%d,"value":{"entries":[{"key":"%c","value":42}]}}`, 7+i, k)
				}
				frame, err := pof.Encode([]any{groups})
				if err != nil {
					t.Fatal(err)
				}
				rpc.answer = frame.Bytes()
				if format == "json" {
					rpc.answer = []byte("\x15" + `[{"entries":[` + rows + "]}]")
				}
				result, err := AggregateKeys(ctx, m, []string{"a"}, nested)
				if (key == "a") != (err == nil) || (result == nil) != (err != nil) {
					t.Fatalf("nested %s: %v %v", key, result, err)
				}
			}
			rpc.expect = nil
			answer("b")
			bad, err := AggregateKeys(ctx, m, []string{}, reduce)
			if err == nil || bad != nil {
				t.Fatalf("accepted invalid reply %x: %v %v", rpc.answer, bad, err)
			}
			check(1)(Aggregate(ctx, m, reduce))
			check(1)(AggregateFilter(ctx, m, filters.Always(), reduce))
			answer("bb")
			bad, err = Aggregate(ctx, m, reduce)
			if err == nil || bad != nil {
				t.Fatalf("accepted invalid reply %x: %v %v", rpc.answer, bad, err)
			}
		})
	}
}
