/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// A process-local relay owns just one session. There is no change to the
// production server's protocol policy or other roles' connections.
type relay struct {
	upstream *grpc.ClientConn
	server   *grpc.Server
	protocol string
	address  string
	mu       sync.Mutex
	open     map[*stream]struct{}
	gate     chan struct{}
	waiting  int
}

type stream struct{ cancel context.CancelFunc }

func newRelay(address, protocol string) (*relay, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	r := &relay{upstream: conn, protocol: protocol, address: l.Addr().String(), open: make(map[*stream]struct{})}
	r.server = grpc.NewServer(grpc.UnknownServiceHandler(r.forward))
	go func() { _ = r.server.Serve(l) }()
	return r, nil
}

func (r *relay) close() {
	r.server.Stop()
	_ = r.upstream.Close()
}

func (r *relay) enter(ctx context.Context, s *stream) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for r.gate != nil {
		wait := r.gate
		r.waiting++
		r.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-wait:
		}
		r.mu.Lock()
		r.waiting--
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	r.open[s] = struct{}{}
	return nil
}

func (r *relay) forward(_ any, down grpc.ServerStream) error {
	method, _ := grpc.MethodFromServerStream(down)
	if method == v1.ProxyService_SubChannel_FullMethodName && r.protocol == "v0" {
		return status.Error(codes.Unimplemented, "unknown service coherence.proxy.v1.ProxyService")
	}
	ctx, cancel := context.WithCancel(down.Context())
	defer cancel()
	if method == v0.NamedCacheService_Events_FullMethodName || method == v1.ProxyService_SubChannel_FullMethodName {
		s := &stream{cancel}
		if err := r.enter(ctx, s); err != nil {
			return err
		}
		defer func() { r.mu.Lock(); delete(r.open, s); r.mu.Unlock() }()
	}
	up, err := r.upstream.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, method)
	if err != nil {
		return err
	}
	// Empty retains all fields as unknown bytes, including IDs and controls.
	go func() {
		defer func() { _ = up.CloseSend() }()
		for {
			msg := &emptypb.Empty{}
			if down.RecvMsg(msg) != nil || up.SendMsg(msg) != nil {
				return
			}
		}
	}()
	for {
		msg := &emptypb.Empty{}
		err = up.RecvMsg(msg)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err = down.SendMsg(msg); err != nil {
			return err
		}
	}
}

// Wait until both the old handlers have exited and the client has initiated
// their replacements. A private view owns a second independent stream.
func (r *relay) interrupt(ctx context.Context, count int) error {
	r.mu.Lock()
	if r.gate != nil || len(r.open) != count {
		r.mu.Unlock()
		return &fault{"INTERRUPTED", "unexpected active stream count"}
	}
	r.gate = make(chan struct{})
	for s := range r.open {
		s.cancel()
	}
	r.mu.Unlock()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		r.mu.Lock()
		held := len(r.open) == 0 && r.waiting == count
		r.mu.Unlock()
		if held {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func (r *relay) resume() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gate != nil {
		close(r.gate)
		r.gate = nil
	}
}
