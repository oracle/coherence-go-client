/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"testing"

	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The same cache name is empty and unavailable in the default scope.
type metadataClient struct{ pb.NamedCacheServiceClient }

func (metadataClient) Size(_ context.Context, r *pb.SizeRequest, _ ...grpc.CallOption) (*wrapperspb.Int32Value, error) {
	if r.Scope == "blue" {
		return wrapperspb.Int32(3), nil
	}
	return wrapperspb.Int32(0), nil
}
func (metadataClient) IsEmpty(_ context.Context, r *pb.IsEmptyRequest, _ ...grpc.CallOption) (*wrapperspb.BoolValue, error) {
	return wrapperspb.Bool(r.Scope != "blue"), nil
}
func (metadataClient) IsReady(_ context.Context, r *pb.IsReadyRequest, _ ...grpc.CallOption) (*wrapperspb.BoolValue, error) {
	return wrapperspb.Bool(r.Scope == "blue"), nil
}
func (metadataClient) ContainsKey(_ context.Context, r *pb.ContainsKeyRequest, _ ...grpc.CallOption) (*wrapperspb.BoolValue, error) {
	return wrapperspb.Bool(r.Scope == "blue"), nil
}

func TestMetadataScope(t *testing.T) {
	for _, format := range []string{"json", "pof"} {
		for _, scope := range []string{"", "blue"} {
			t.Run(format+"/"+scope, func(t *testing.T) {
				s, _ := scriptedSession(t, "v0", false, nil, WithFormat(format), WithScope(scope))
				m, err := GetNamedMap[string, int32](s, "map")
				if err != nil {
					t.Fatal(err)
				}
				cache, err := GetNamedCache[string, int32](s, "cache")
				if err != nil {
					t.Fatal(err)
				}
				ctx := t.Context()
				for _, h := range []NamedMap[string, int32]{m, cache} {
					h.getBaseClient().client = metadataClient{}
					blue := scope == "blue"
					want := 0
					if blue {
						want = 3
					}
					if n, e := h.Size(ctx); e != nil || n != want {
						t.Errorf("%s size = %d, %v", h.Name(), n, e)
					}
					if empty, e := h.IsEmpty(ctx); e != nil || empty == blue {
						t.Errorf("%s empty = %t, %v", h.Name(), empty, e)
					}
					if ready, e := h.IsReady(ctx); e != nil || ready != blue {
						t.Errorf("%s ready = %t, %v", h.Name(), ready, e)
					}
					if found, e := h.ContainsKey(ctx, "a"); e != nil || found != blue {
						t.Errorf("%s found = %t, %v", h.Name(), found, e)
					}
				}
			})
		}
	}
}
