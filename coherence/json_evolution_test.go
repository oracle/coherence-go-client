/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	j "github.com/oracle/coherence-go-client/v2/coherence/jsonvalue"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type evolvingJSONValue struct {
	state j.State
	names []string
	calls *int
}

func (v evolvingJSONValue) MarshalJSON() ([]byte, error) {
	*v.calls++
	return j.MergeForMarshal([]byte(`{}`), v.names, v.state, j.Limits{})
}

type evolutionWriteTrap struct {
	pb.NamedCacheServiceClient
	calls int
}

func (c *evolutionWriteTrap) Put(context.Context, *pb.PutRequest, ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	c.calls++
	return nil, errors.New("unexpected put dispatch")
}

func (c *evolutionWriteTrap) PutAll(context.Context, *pb.PutAllRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	c.calls++
	return nil, errors.New("unexpected putAll dispatch")
}

func TestJSONEvolutionStopsIncompatibleWrites(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := scriptedSession(t, protocol, false, nil)
			m, err := GetNamedMap[string, evolvingJSONValue](s, "json-evolution-local")
			if err != nil {
				t.Fatal(err)
			}
			trap := &evolutionWriteTrap{}
			if protocol == "v0" {
				m.getBaseClient().client = trap
			}
			for _, tc := range []struct {
				raw   string
				names []string
				want  error
			}{
				{`{"future":"<"}`, nil, j.ErrEncoding},
				{`{"future":[{"nested":"&"}]}`, nil, j.ErrEncoding},
				{`{"future":"safe"}`, []string{"changed"}, j.ErrSchema},
			} {
				state, err := j.CaptureObject([]byte(tc.raw), nil, j.Limits{})
				if err != nil {
					t.Fatal(err)
				}
				count := 0
				value := evolvingJSONValue{state, tc.names, &count}
				if _, err := NewSerializer[evolvingJSONValue]("json").Serialize(value); !errors.Is(err, tc.want) {
					t.Fatalf("serializer: %v", err)
				}
				if _, err := m.Put(t.Context(), "key", value); !errors.Is(err, tc.want) {
					t.Fatalf("put: %v", err)
				}
				if err := m.PutAll(t.Context(), map[string]evolvingJSONValue{"key": value}); !errors.Is(err, tc.want) {
					t.Fatalf("putAll: %v", err)
				}
				if count != 3 || trap.calls != 0 {
					t.Fatalf("encoding=%d dispatch=%d", count, trap.calls)
				}
				select {
				case call := <-calls:
					t.Fatalf("unexpected v1 dispatch: %+v", call)
				default:
				}
			}
			state, err := j.CaptureObject([]byte(`{"future":"\u003c","text":"<>","null":null}`), nil, j.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			count := 0
			encoded, err := NewSerializer[evolvingJSONValue]("json").Serialize(evolvingJSONValue{state, nil, &count})
			if err != nil || count != 1 || string(encoded) != "\x15"+`{"future":"\u003c","text":"\u003c\u003e","null":null}` {
				t.Fatalf("valid encoded value: %s %v", encoded, err)
			}
			ordinary, err := json.Marshal(map[string]string{"value": "<"})
			if err != nil || string(ordinary) != `{"value":"\u003c"}` {
				t.Fatalf("ordinary behavior: %s %v", ordinary, err)
			}
		})
	}
}
