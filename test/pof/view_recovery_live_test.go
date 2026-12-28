/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Forward the real fixture RPCs. On demand drop one event and end only the
// view stream. The source stream (including any near cache) remains usable.
type gapRelay struct {
	conn                   *grpc.ClientConn
	observe                func(method string, request bool, frame []byte)
	sourceReady, interrupt atomic.Bool
	generation, opened     atomic.Int32
}

func (r *gapRelay) forward(_ any, down grpc.ServerStream) error {
	method, _ := grpc.MethodFromServerStream(down)
	events := method == v0.NamedCacheService_Events_FullMethodName || method == v1.ProxyService_SubChannel_FullMethodName
	generation := r.generation.Load()
	if events {
		r.opened.Add(1)
	}
	view := r.sourceReady.Load() && events
	up, err := r.conn.NewStream(down.Context(), &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, method)
	if err != nil {
		return err
	}
	// Empty preserves all fields as unknown data, including the original
	// serialized keys, values, masks and request IDs.
	go func() {
		defer func() { _ = up.CloseSend() }()
		for {
			request := &emptypb.Empty{}
			if down.RecvMsg(request) != nil {
				return
			}
			if r.observe != nil {
				r.observe(method, true, request.ProtoReflect().GetUnknown())
			}
			if up.SendMsg(request) != nil {
				return
			}
		}
	}()
	for {
		response := &emptypb.Empty{}
		err = up.RecvMsg(response)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if events && generation != r.generation.Load() {
			return status.Error(codes.Unavailable, "lost event stream")
		}
		if view && r.interrupt.Swap(false) {
			return status.Error(codes.Unavailable, "lost view event")
		}
		if r.observe != nil {
			r.observe(method, false, response.ProtoReflect().GetUnknown())
		}
		if err = down.SendMsg(response); err != nil {
			return err
		}
	}
}

func TestLiveCQCRecovery(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires an isolated conversion fixture")
	}
	for _, mode := range []string{"json", "json-near", "pof"} {
		for _, storage := range []string{"java", "pof"} {
			t.Run(mode+"/"+storage, func(t *testing.T) {
				runRecovery(t, address, mode, storage)
			})
		}
	}
}

func startGapRelay(t *testing.T, address string, observe func(string, bool, []byte)) (string, *gapRelay) {
	t.Helper()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	relay := &gapRelay{conn: conn, observe: observe}
	server := grpc.NewServer(grpc.UnknownServiceHandler(relay.forward))
	t.Cleanup(server.Stop)
	go func() { _ = server.Serve(l) }()
	return l.Addr().String(), relay
}

func runRecovery(t *testing.T, address, mode, storage string) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	local, relay := startGapRelay(t, address, nil)
	format := mode
	var options []func(*coherence.CacheOptions)
	if mode == "json-near" {
		format = "json"
		options = append(options, coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 10}))
	}
	open := func(addr string) *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat(format))
		if err != nil {
			t.Fatal(err)
		}
		checkNegotiated(t, s, format)
		return s
	}
	reader := open(local)
	defer reader.Close()
	peer := open(address)
	defer peer.Close()
	name := storage + "-recover-" + uuid.NewString()
	cache, err := coherence.GetNamedCache[string, int32](reader, name, options...)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := coherence.GetNamedCache[string, int32](peer, name)
	if err != nil {
		t.Fatal(err)
	}
	put := func(n int32) {
		if _, err := writer.Put(ctx, "a", n); err != nil {
			t.Fatal(err)
		}
	}
	put(12)
	if n, err := cache.Get(ctx, "a"); err != nil || n == nil || *n != 12 {
		t.Fatal(n, err)
	}
	relay.sourceReady.Store(true)
	v, err := coherence.NewContinuousQueryCache(ctx, cache, aboveTen())
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	for i := int32(1); i <= 3; i++ {
		relay.interrupt.Store(true)
		put(12 + i)
		awaitView(t, v, map[string]int32{"a": 12 + i})
		if status := v.Status(); status.ResyncCount != uint64(i) || status.LastError == nil {
			t.Fatal(status)
		}
	}
	for i := int32(0); i < 48; i++ {
		put(i)
	}
	awaitView(t, v, map[string]int32{"a": 47})
	if err = writer.Clear(ctx); err != nil {
		t.Fatal(err)
	}
	awaitView(t, v, map[string]int32{})
	if _, err = writer.PutWithExpiry(ctx, "a", 25, 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	awaitView(t, v, map[string]int32{"a": 25})
	awaitView(t, v, map[string]int32{})
	put(34)
	awaitView(t, v, map[string]int32{"a": 34})
	if err = writer.Truncate(ctx); err != nil {
		t.Fatal(err)
	}
	put(45)
	awaitView(t, v, map[string]int32{"a": 45})
	if s := v.Status(); s.ResyncCount != 4 {
		t.Fatal(s)
	}
	fresh := map[string]int32{}
	for row := range writer.EntrySetFilter(ctx, aboveTen()) {
		if row.Err != nil {
			t.Fatal(row.Err)
		}
		fresh[row.Key] = row.Value
	}
	awaitView(t, v, fresh)
	cache.Release()
	viewState(t, v, coherence.ViewClosed)
	v.Close()

	cache, err = coherence.GetNamedCache[string, int32](reader, name)
	if err != nil {
		t.Fatal(err)
	}
	active, err := coherence.NewContinuousQueryCache(ctx, cache, aboveTen())
	if err != nil {
		t.Fatal(err)
	}
	defer active.Close()
	if err = writer.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
	viewState(t, active, coherence.ViewClosed)
	active.Close()
	replacement, err := coherence.GetNamedCache[string, int32](peer, name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = replacement.Put(ctx, "a", 56); err != nil {
		t.Fatal(err)
	}
	if _, _, err = active.Get("a"); !errors.Is(err, coherence.ErrViewClosed) {
		t.Fatal(err)
	}
	current, err := coherence.NewContinuousQueryCache(ctx, replacement, aboveTen())
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	awaitView(t, current, map[string]int32{"a": 56})
	peer.Close()
	viewState(t, current, coherence.ViewClosed)
}
