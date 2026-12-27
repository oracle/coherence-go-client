/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"fmt"
	"maps"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Hold the real proxy's terminal replies and forward the matching real
// events first. This modifies timing only, never a filter or result.
type viewBarrier struct {
	v1.UnimplementedProxyServiceServer
	upstream v1.ProxyServiceClient
	writer   coherence.NamedMap[string, int32]
	writes   atomic.Int32
}

func (b *viewBarrier) SubChannel(down v1.ProxyService_SubChannelServer) error {
	up, err := b.upstream.SubChannel(down.Context())
	if err != nil {
		return err
	}
	go func() {
		defer func() { _ = up.CloseSend() }()
		for {
			req, err := down.Recv()
			if err != nil || up.Send(req) != nil {
				return
			}
		}
	}()
	// Each channel starts with Ensure. Only the view channel continues
	// with the two listener registrations, snapshot and first repair.
	values := []int32{1, 15, 16, 17}
	complete := 0
	for {
		resp, err := up.Recv()
		if err != nil {
			return err
		}
		if resp.GetComplete() != nil {
			if complete > 0 && complete <= len(values) {
				if _, err = b.writer.Put(down.Context(), "a", values[complete-1]); err != nil {
					return err
				}
				for {
					event, err := up.Recv()
					if err != nil {
						return err
					}
					if event.Id != 0 {
						return fmt.Errorf("unexpected message ahead of event: %v", event)
					}
					if err = down.Send(event); err != nil {
						return err
					}
					if event.GetMessage() != nil {
						break
					}
				}
				b.writes.Add(1)
			}
			complete++
		}
		if err = down.Send(resp); err != nil {
			return err
		}
	}
}

func TestLiveCQCBarriers(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" || os.Getenv("GO_POF_TEST_PROTOCOL") == "0" {
		t.Skip("requires a v1 conversion fixture")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"pof", "java"} {
			t.Run(format+"/"+store, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				session := func(addr string) *coherence.Session {
					s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat(format))
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(s.Close)
					return s
				}
				name := store + "-barrier-" + uuid.NewString()
				writer, err := coherence.GetNamedMap[string, int32](session(address), name)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := writer.Destroy(ctx); err != nil {
						t.Error(err)
					}
				}()
				if err = writer.PutAll(ctx, map[string]int32{"a": 12, "outside": 99}); err != nil {
					t.Fatal(err)
				}
				conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = conn.Close() }()
				l, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				server := grpc.NewServer()
				defer server.Stop()
				b := &viewBarrier{upstream: v1.NewProxyServiceClient(conn), writer: writer}
				v1.RegisterProxyServiceServer(server, b)
				go func() { _ = server.Serve(l) }()
				reader := session(l.Addr().String())
				defer reader.Close()
				cache, err := coherence.GetNamedCache[string, int32](reader, name)
				if err != nil {
					t.Fatal(err)
				}
				view, err := coherence.NewContinuousQueryCache(ctx, cache, aboveTen())
				if err != nil {
					t.Fatal(err)
				}
				defer view.Close()
				got, err := view.Snapshot()
				if err != nil || b.writes.Load() != 4 || !maps.Equal(got, map[string]int32{"a": 17, "outside": 99}) {
					t.Fatalf("writes %d, initial snapshot %v, %v", b.writes.Load(), got, err)
				}
			})
		}
	}
}
