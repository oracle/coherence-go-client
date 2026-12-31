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
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"testing"
)

type queryMembershipPeer struct {
	pb.NamedCacheServiceClient
	rows  []*pb.Entry
	calls int
}

func (p *queryMembershipPeer) EntrySet(context.Context, *pb.EntrySetRequest, ...grpc.CallOption) (pb.NamedCacheService_EntrySetClient, error) {
	p.calls++
	return &extractionRows[pb.Entry]{rows: p.rows}, nil
}
func (p *queryMembershipPeer) KeySet(context.Context, *pb.KeySetRequest, ...grpc.CallOption) (pb.NamedCacheService_KeySetClient, error) {
	p.calls++
	out := new(extractionRows[wrapperspb.BytesValue])
	for _, row := range p.rows {
		out.rows = append(out.rows, wrapperspb.Bytes(row.Key))
	}
	return out, nil
}

func TestQueryMembership(t *testing.T) {
	for _, proto := range []string{"v0", "v1"} {
		for _, format := range []string{"json", "pof"} {
			for _, encoding := range []string{"typed", "encoded"} {
				if encoding == "encoded" && format == "pof" {
					continue
				}
				t.Run(proto+"/"+format+"/"+encoding, func(t *testing.T) {
					s, calls := scriptedSession(t, proto, false, nil, WithFormat(format))
					invalid := ErrInvalidJSONKey
					if format == "pof" {
						s.pofCodec = pof.NewCodec(nil)
						invalid = pof.ErrUnsupported
					}
					m, err := GetNamedMap[string, int32](s, "selected")
					if err != nil {
						t.Fatal(err)
					}
					bc := m.getBaseClient()
					peer := new(queryMembershipPeer)
					if proto == "v0" {
						bc.client = peer
					}
					marshals := 0
					selector := func(keys ...string) filters.Filter {
						if encoding == "typed" {
							return filters.InKeySet(nil, keys...)
						}
						raw, err := json.Marshal(append([]string{}, keys...))
						if err != nil {
							t.Fatal(err)
						}
						return encodedGuard{calls: &marshals, data: `{"@class":"util.filter.InKeySetFilter","filter":{"@class":"filter.AlwaysFilter"},"keys":` + string(raw) + `}`}
					}
					for _, e := range StreamEntries(t.Context(), m, selector()) {
						t.Fatalf("empty result %v", e)
					}
					if peer.calls != 0 {
						t.Fatal("sent empty request")
					}
					row := func(k string) *pb.Entry {
						key, e := bc.keySerializer.Serialize(k)
						if e != nil {
							t.Fatal(e)
						}
						v, e := bc.valueSerializer.Serialize(0)
						if e != nil {
							t.Fatal(e)
						}
						return &pb.Entry{Key: key, Value: v}
					}
					a, b, x := row("a"), row("b"), row("x")
					repeated := row("a")
					if format == "json" {
						repeated.Key = []byte("\x15\"\\u0061\"")
					}
					scope := selector("a", "b")
					for _, mode := range []string{"entries", "values", "keys"} {
						for _, tc := range []struct {
							rows  []*pb.Entry
							count int
							fail  bool
						}{
							{[]*pb.Entry{x}, 0, true}, {[]*pb.Entry{a, repeated}, 1, true}, {[]*pb.Entry{a, x}, 1, true}, {[]*pb.Entry{repeated, b}, 2, false}, {[]*pb.Entry{a}, 1, false},
						} {
							before := marshals
							peer.rows = tc.rows
							n := 0
							done := runListenerOp(func() error {
								switch mode {
								case "entries":
									for _, e := range StreamEntries(t.Context(), m, scope) {
										if e != nil {
											return e
										}
										n++
									}
								case "keys":
									for _, e := range StreamKeys(t.Context(), m, scope) {
										if e != nil {
											return e
										}
										n++
									}
								case "values":
									for _, e := range StreamValues(t.Context(), m, scope) {
										if e != nil {
											return e
										}
										n++
									}
								}
								return nil
							})
							if proto == "v1" {
								call := receiveListener(t, calls)
								want := pb1.NamedCacheRequestType_QueryEntries
								if mode == "keys" {
									want = pb1.NamedCacheRequestType_QueryKeys
								}
								if call.request != want {
									t.Fatalf("expected keyed response, got %s", call.request)
								}
								for _, v := range tc.rows {
									if e := call.row(v.Key, v.Value); e != nil {
										t.Fatal(e)
									}
								}
								call.send(t, "ack")
							}
							err := receiveListener(t, done)
							if encoding == "encoded" && marshals != before+1 {
								t.Fatalf("query encoded %d times", marshals-before)
							}
							if n != tc.count || tc.fail && !errors.Is(err, invalid) || !tc.fail && err != nil {
								t.Fatalf("%s: %d rows, %v", mode, n, err)
							}
						}
					}
				})
			}
		}
	}
}

func TestQueryMembershipWidths(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil, WithFormat("pof"))
	s.pofCodec = pof.NewCodec(nil)
	m, err := GetNamedMap[any, int32](s, "widths")
	if err != nil {
		t.Fatal(err)
	}
	bc := m.getBaseClient()
	k, err := bc.keySerializer.Serialize(int64(1))
	if err != nil {
		t.Fatal(err)
	}
	val, err := bc.valueSerializer.Serialize(42)
	if err != nil {
		t.Fatal(err)
	}
	bc.client = &queryMembershipPeer{rows: []*pb.Entry{{Key: k, Value: val}}}
	n := 0
	for _, err := range StreamEntries(t.Context(), m, filters.InKeySet(nil, int32(1))) {
		if !errors.Is(err, pof.ErrUnsupported) {
			t.Fatal(err)
		}
		n++
	}
	if n != 1 {
		t.Fatal("missing wrong-width failure")
	}
}
