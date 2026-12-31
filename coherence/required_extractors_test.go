/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

type requiredExtractorStub struct {
	calls int
	data  string
}

func (*requiredExtractorStub) Extract(any) (int32, error)     { return 0, nil }
func (e *requiredExtractorStub) MarshalJSON() ([]byte, error) { e.calls++; return []byte(e.data), nil }

type unexpectedIndexClient struct{ pb.NamedCacheServiceClient }

func (unexpectedIndexClient) AddIndex(context.Context, *pb.AddIndexRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	return nil, errIndexSent
}
func (unexpectedIndexClient) RemoveIndex(context.Context, *pb.RemoveIndexRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	return nil, errIndexSent
}

var errIndexSent = errors.New("index request sent")

func TestRequiredExtractors(t *testing.T) {
	s, _ := newListenerSession(t, "v0", false)
	ctx := t.Context()
	m, err := GetNamedMap[string, int32](s, "required-extractors")
	if err != nil {
		t.Fatal(err)
	}
	m.getBaseClient().client = unexpectedIndexClient{}
	for _, x := range []extractors.ValueExtractor[any, int32]{nil, (*requiredExtractorStub)(nil), &requiredExtractorStub{data: " null "}} {
		for _, p := range []processors.Processor{processors.ExtractWith(x), processors.Nop().AndThen(processors.ExtractWith(x))} {
			if raw, err := json.Marshal(p); err == nil {
				t.Errorf("invalid extractor accepted in %s", raw)
			}
		}
		for _, err := range []error{AddIndex(ctx, m, x, true), AddIndexWithComparator(ctx, m, x, nil), RemoveIndex(ctx, m, x)} {
			if err == nil || errors.Is(err, errIndexSent) {
				t.Errorf("missing extractor reached transport: %v", err)
			}
		}
	}
	custom := &requiredExtractorStub{data: `{"@class":"example.Custom"}`}
	if _, err := json.Marshal(processors.ExtractWith[int32](custom)); err != nil || custom.calls != 1 {
		t.Fatalf("custom extractor %d: %v", custom.calls, err)
	}
	if err := AddIndex[string, int32, any, int32](ctx, m, custom, false); !errors.Is(err, errIndexSent) || custom.calls != 2 {
		t.Fatalf("custom index %d: %v", custom.calls, err)
	}
}
