/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"io"
	"testing"

	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type projectionPeer struct {
	pb.NamedCacheServiceClient
	keys, results []string
	failed        error
}

type extractionRows[T any] struct {
	grpc.ClientStream
	rows     []*T
	terminal error
}

func (s *extractionRows[T]) Recv() (*T, error) {
	if len(s.rows) == 0 {
		if s.terminal != nil {
			return nil, s.terminal
		}
		return nil, io.EOF
	}
	item := s.rows[0]
	s.rows = s.rows[1:]
	return item, nil
}

func (p *projectionPeer) KeySet(_ context.Context, req *pb.KeySetRequest, _ ...grpc.CallOption) (pb.NamedCacheService_KeySetClient, error) {
	if string(req.Filter) != "predicate" {
		return nil, errors.New("wrong predicate")
	}
	s := new(extractionRows[wrapperspb.BytesValue])
	for _, key := range p.keys {
		s.rows = append(s.rows, wrapperspb.Bytes([]byte("\x15"+key)))
	}
	return s, nil
}

func (p *projectionPeer) InvokeAll(_ context.Context, req *pb.InvokeAllRequest, _ ...grpc.CallOption) (pb.NamedCacheService_InvokeAllClient, error) {
	if string(req.Filter) != "predicate" || string(req.Processor) != "extractor" {
		return nil, errors.New("wrong projection request")
	}
	s := &extractionRows[pb.Entry]{terminal: p.failed}
	for _, key := range p.results {
		s.rows = append(s.rows, &pb.Entry{Key: []byte("\x15" + key), Value: []byte("\x151")})
	}
	return s, nil
}

func TestProjectionV0Membership(t *testing.T) {
	const a, b = `"a"`, `"b"`
	failure := errors.New("partial response")
	for _, tc := range []struct {
		name       string
		keys, rows []string
		terminal   error
		ok         bool
	}{
		{"empty", nil, nil, nil, true},
		{"different order", []string{a, b}, []string{b, a}, nil, true},
		{"escaping", []string{a}, []string{`"\u0061"`}, nil, true},
		{"clean omission", []string{a}, nil, nil, false},
		{"missing last", []string{a, b}, []string{a}, nil, false},
		{"duplicate", []string{a, b}, []string{a, a}, nil, false},
		{"duplicate key query", []string{a, a}, []string{a}, nil, false},
		{"wrong key", []string{a}, []string{b}, nil, false},
		{"malformed", []string{"{"}, nil, nil, false},
		{"terminal", []string{a}, []string{a}, failure, false},
		{"capacity", []string{a, b, `"c"`}, nil, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := viewStream[string, int]{bc: &baseClient[string, int]{
				session: &Session{}, sessionOpts: &SessionOptions{}, format: "json",
				keySerializer: NewSerializer[string]("json"), client: &projectionPeer{keys: tc.keys, results: tc.rows, failed: tc.terminal},
			}, server: &serverProjection{entries: 2, bytes: 32, processor: []byte("extractor")}}
			n := 0
			err := s.query(t.Context(), []byte("predicate"), func(_, v []byte) error { n++; return nil })
			if (err == nil) != tc.ok || tc.terminal != nil && !errors.Is(err, tc.terminal) || tc.ok && n != len(tc.keys) {
				t.Fatalf("rows %d, error %v", n, err)
			}
		})
	}
}
