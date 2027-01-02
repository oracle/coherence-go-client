/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"sync/atomic"

	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

// On a shared v1 stream the caller can abandon a request while the
// writer is still scheduled. Exactly one of Send and abandonment wins
// this claim. A caller that wins knows no later Send can take place.
type mutationDispatch struct{ claimed atomic.Bool }

func (d *mutationDispatch) begin() bool {
	return d == nil || d.claimed.CompareAndSwap(false, true)
}

func (d *mutationDispatch) finish(err error) error {
	if d == nil || err == nil || d.begin() {
		return err
	}
	if _, rejected := err.(proxyRejection); rejected {
		return err
	}
	return errors.Join(ErrUncertainMutation, err)
}

// Only a matching Error is a remote rejection. A locally rejected
// malformed envelope is not an answer from the handler.
type proxyRejection string

func (e proxyRejection) Error() string { return string(e) }

func (r *responseMessage) failure(message string) error {
	if r.malformed {
		return errors.New(message)
	}
	return proxyRejection(message)
}

func cacheMutation(kind pb1.NamedCacheRequestType) *mutationDispatch {
	switch kind {
	case pb1.NamedCacheRequestType_Clear, pb1.NamedCacheRequestType_Truncate,
		pb1.NamedCacheRequestType_Index, pb1.NamedCacheRequestType_Destroy,
		pb1.NamedCacheRequestType_Put, pb1.NamedCacheRequestType_PutAll, pb1.NamedCacheRequestType_PutIfAbsent,
		pb1.NamedCacheRequestType_Remove, pb1.NamedCacheRequestType_RemoveMapping,
		pb1.NamedCacheRequestType_Replace, pb1.NamedCacheRequestType_ReplaceMapping,
		pb1.NamedCacheRequestType_Invoke:
		return &mutationDispatch{}
	}
	return nil
}

// v0 has a distinct RPC per operation. Observe actual outbound payloads
// rather than assuming a call waiting for a connection has been sent.
// The transport reports trailers for a completed server operation.
type legacyAttempt struct {
	sent, trailers atomic.Bool
}

type legacyStats struct{}

func (legacyStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (legacyStats) HandleConn(context.Context, stats.ConnStats)                       {}
func (legacyStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (legacyStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	a, _ := ctx.Value(legacyStats{}).(*legacyAttempt)
	if a == nil {
		return
	}
	switch event.(type) {
	case *stats.OutPayload:
		a.sent.Store(true)
	case *stats.InTrailer:
		a.trailers.Store(true)
	}
}

func withRPCCause(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); err != nil && cause != nil && !errors.Is(err, cause) {
		return errors.Join(err, cause)
	}
	return err
}

func (a *legacyAttempt) finish(ctx context.Context, err error) error {
	if err == nil || a.trailers.Load() {
		return err
	}
	err = withRPCCause(ctx, err)
	if a.sent.Load() {
		return errors.Join(ErrUncertainMutation, err)
	}
	return err
}

func legacyMutation(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	switch req.(type) {
	case *pb.ClearRequest, *pb.TruncateRequest, *pb.DestroyRequest, *pb.AddIndexRequest, *pb.RemoveIndexRequest,
		*pb.PutRequest, *pb.PutAllRequest, *pb.PutIfAbsentRequest, *pb.RemoveRequest, *pb.RemoveMappingRequest,
		*pb.ReplaceRequest, *pb.ReplaceMappingRequest, *pb.InvokeRequest:
		a := &legacyAttempt{}
		err := invoke(context.WithValue(ctx, legacyStats{}, a), method, req, reply, cc, opts...)
		return a.finish(ctx, err)
	default:
		return withRPCCause(ctx, invoke(ctx, method, req, reply, cc, opts...))
	}
}
