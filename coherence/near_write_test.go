/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"testing"

	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type refreshWriteCall struct {
	finish chan error
}

type refreshWriteClient struct {
	*nearTestClient
	calls chan refreshWriteCall
	match bool
}

func (c *refreshWriteClient) wait(ctx context.Context) error {
	call := refreshWriteCall{finish: make(chan error, 1)}
	select {
	case c.calls <- call:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-call.finish:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *refreshWriteClient) Put(ctx context.Context, _ *pb.PutRequest, _ ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	return wrapperspb.Bytes([]byte("\x15\"initial\"")), c.wait(ctx)
}

func (c *refreshWriteClient) PutAll(ctx context.Context, _ *pb.PutAllRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, c.wait(ctx)
}

func (c *refreshWriteClient) ReplaceMapping(ctx context.Context, _ *pb.ReplaceMappingRequest, _ ...grpc.CallOption) (*wrapperspb.BoolValue, error) {
	return wrapperspb.Bool(c.match), c.wait(ctx)
}

func warmRefresh(t *testing.T, m NamedMap[int, string], rpc *nearTestClient, key int, value string) {
	t.Helper()
	done := runListenerOp(func() error {
		v, err := m.Get(t.Context(), key)
		if err == nil && (v == nil || *v != value) {
			return errors.New("wrong remote value")
		}
		return err
	})
	receiveListener(t, rpc.gets) <- &pb.OptionalValue{Present: true, Value: nearRow(key, value).Value}
	requireListenerSuccess(t, done)
}

func refreshEvent(m NamedMap[int, string], deleted bool, value string) {
	bc := m.getBaseClient()
	ids := []int64{bc.listeners.filters[defaultFilter].filterID}
	row := nearRow(0, value)
	e := &pb.MapEventResponse{Id: 2, Key: row.Key, NewValue: row.Value, FilterIds: ids}
	if deleted {
		e.Id, e.NewValue = 3, nil
	}
	bc.dispatchMapEvent(newMapEvent(m, e), ids)
}

func TestNearRefreshWriteFreshness(t *testing.T) {
	for _, operation := range []string{"put", "bulk", "replace"} {
		for _, change := range []string{"updated", "deleted", "unobserved"} {
			for _, terminal := range []string{"complete", "error", "cancel", "unmatched"} {
				if terminal == "unmatched" && operation != "replace" {
					continue
				}
				t.Run(operation+"/"+change+"/"+terminal, func(t *testing.T) {
					m, rpc, _ := nearTestMap(t)
					bc := m.getBaseClient()
					client := &refreshWriteClient{nearTestClient: rpc, calls: make(chan refreshWriteCall, 1), match: terminal != "unmatched"}
					bc.client = client
					warmRefresh(t, m, rpc, 0, "initial")
					warmRefresh(t, m, rpc, 1, "unrelated")
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					writing := runListenerOp(func() error {
						switch operation {
						case "put":
							_, err := m.Put(ctx, 0, "mine")
							return err
						case "bulk":
							return m.PutAll(ctx, map[int]string{0: "mine"})
						default:
							matched, err := m.ReplaceMapping(ctx, 0, "initial", "mine")
							if err == nil && matched != client.match {
								return errors.New("changed conditional outcome")
							}
							return err
						}
					})
					call := receiveListener(t, client.calls)
					if bc.nearCache.Get(0) != nil || bc.nearCache.Get(1) == nil {
						t.Fatal("local write did not fence exactly its target")
					}
					if change != "unobserved" {
						refreshEvent(m, false, "mine")
						refreshEvent(m, change == "deleted", "newer")
					}
					// A read can finish during the write. Its result must not
					// remain resident after that write settles ambiguously.
					warmRefresh(t, m, rpc, 0, "in-flight read")
					switch terminal {
					case "cancel":
						cancel()
					case "error":
						call.finish <- errors.New("remote write failed")
					default:
						call.finish <- nil
					}
					err := receiveListener(t, writing)
					if (err != nil) != (terminal == "error" || terminal == "cancel") {
						t.Fatal("wrong terminal result", err)
					}
					if terminal == "cancel" && !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
					if bc.nearCache.Get(0) != nil || bc.nearCache.Get(1) == nil || len(client.calls) != 0 {
						t.Fatal("completion warmed stale data, changed an unrelated key or replayed")
					}
					warmRefresh(t, m, rpc, 0, "authoritative")
					// Peer-only events still refresh residents on the same handle.
					refreshEvent(m, false, "peer")
					if v, err := m.Get(t.Context(), 0); err != nil || v == nil || *v != "peer" {
						t.Fatal("resident event refresh lost", v, err)
					}
					noNearFills(t, m)
				})
			}
		}
	}
}

func TestNearRefreshWriteFillAndLifetime(t *testing.T) {
	m, rpc, _ := nearTestMap(t)
	bc := m.getBaseClient()
	client := &refreshWriteClient{nearTestClient: rpc, calls: make(chan refreshWriteCall, 2)}
	bc.client = client
	old := runListenerOp(func() error { _, err := m.Get(t.Context(), 0); return err })
	reply := receiveListener(t, rpc.gets)
	write := func() <-chan error {
		return runListenerOp(func() error { _, err := m.Put(t.Context(), 0, "mine"); return err })
	}
	first := write()
	a := receiveListener(t, client.calls)
	second := write()
	b := receiveListener(t, client.calls)
	reply <- &pb.OptionalValue{Present: true, Value: nearRow(0, "old").Value}
	requireListenerSuccess(t, old)
	if bc.nearCache.Size() != 0 {
		t.Fatal("pre-write read warmed the front")
	}
	warmRefresh(t, m, rpc, 0, "during")
	a.finish <- nil
	requireListenerSuccess(t, first)
	if bc.nearCache.Size() != 0 {
		t.Fatal("first completion retained in-flight read")
	}
	late := runListenerOp(func() error { _, err := m.Get(t.Context(), 0); return err })
	reply = receiveListener(t, rpc.gets)
	bc.nearLifecycle(Truncated)
	b.finish <- nil
	requireListenerSuccess(t, second)
	reply <- &pb.OptionalValue{Present: true, Value: nearRow(0, "late").Value}
	requireListenerSuccess(t, late)
	if bc.nearCache.Size() != 0 {
		t.Fatal("retired fill or write completion crossed truncate")
	}
	warmRefresh(t, m, rpc, 0, "reused")
	noNearFills(t, m)
}
