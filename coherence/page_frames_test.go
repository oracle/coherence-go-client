/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"io"
	"testing"
	"testing/synctest"

	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"
)

type pageFrameClient struct {
	pb.NamedCacheServiceClient
	rows []*pb.EntryResult
}

type pageFrameStream struct {
	pb.NamedCacheService_NextEntrySetPageClient
	rows []*pb.EntryResult
}

func (s *pageFrameStream) Recv() (*pb.EntryResult, error) {
	if len(s.rows) == 0 {
		return nil, io.EOF
	}
	row := s.rows[0]
	s.rows = s.rows[1:]
	return row, nil
}

func (c *pageFrameClient) NextEntrySetPage(_ context.Context, req *pb.PageRequest, _ ...grpc.CallOption) (pb.NamedCacheService_NextEntrySetPageClient, error) {
	if len(req.Cookie) > 0 {
		return nil, io.ErrUnexpectedEOF
	}
	return &pageFrameStream{rows: c.rows}, nil
}

func TestEntryPageFrames(t *testing.T) {
	ready, _ := newListenerSession(t, "v1", false)
	for _, format := range []string{"json", "pof"} {
		for _, v1 := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				base, w := pageTestMap(ready)
				close(w.resume)
				s := base.session
				s.sessOpts.Format = format
				m := &NamedMapClient[int32, string]{baseClient: newBaseClient[int32, string](s, "pages", format, s.sessOpts, &CacheOptions{})}
				encode := func(v any) []byte {
					b, err := NewSerializer[any](format).Serialize(v)
					if err != nil {
						t.Fatal(err)
					}
					return b
				}
				for _, broken := range []bool{true, false} {
					rows := []*pb.EntryResult{{}, {Key: encode(int32(1)), Value: encode(nil)}, {Key: encode(int32(2)), Value: encode("")}}
					if broken {
						rows[0].Cookie = []byte("next")
						rows = append(rows, &pb.EntryResult{Key: encode(int32(3))})
					}
					if !v1 {
						s.v1StreamManagerCache = nil
						m.client = &pageFrameClient{rows: rows}
					} else {
						go func() {
							id := <-w.sent
							stream := s.v1StreamManagerCache
							sendPageBytes(t, stream, id, string(rows[0].Cookie))
							for _, row := range rows[1:] {
								data, err := anypb.New(&pb1.BinaryKeyAndValue{Key: row.Key, Value: row.Value})
								if err != nil {
									t.Error(err)
									return
								}
								stream.processResponse(id, &responseMessage{namedCacheResponse: &pb1.NamedCacheResponse{Message: data}})
							}
							stream.processResponse(id, &responseMessage{complete: true})
						}()
					}
					n := 0
					for row, err := range PagedEntries(t.Context(), m) {
						n++
						switch n {
						case 1:
							if err != nil || row.Key != 1 || row.Value != nil {
								t.Fatalf("null: %+v %v", row, err)
							}
						case 2:
							if err != nil || row.Key != 2 || row.Value == nil || *row.Value != "" {
								t.Fatalf("empty string: %+v %v", row, err)
							}
						case 3:
							if !broken || err == nil || err.Error() != "missing value in entry page" {
								t.Fatalf("unframed value: %+v %v", row, err)
							}
						default:
							t.Fatal("extra row")
						}
					}
					if n != 2 && !broken || n != 3 && broken {
						t.Fatalf("broken=%v, got %d results", broken, n)
					}
					synctest.Wait()
					if v1 {
						checkNoPendingRequests(t, s)
					}
				}
			})
		}
	}
}
