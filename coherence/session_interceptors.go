/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"fmt"
	"slices"

	"google.golang.org/grpc"
)

// WithUnaryInterceptors appends client interceptors for unary gRPC calls.
// Repeated options compose in declaration order: the first interceptor is
// outermost. The option copies the supplied slice immediately; NewSession and
// GetOptions also copy their lists. Function values and captured state are
// shared, so interceptors must support concurrent use. Nil elements are rejected
// before dialing; an empty list does nothing.
//
// v0 cache operations include unary RPCs. v1 cache, queue and topic operations
// use streaming RPCs and require WithStreamInterceptors instead.
func WithUnaryInterceptors(interceptors ...grpc.UnaryClientInterceptor) func(*SessionOptions) {
	owned := slices.Clone(interceptors)
	return func(o *SessionOptions) {
		o.UnaryInterceptors = append(slices.Clone(o.UnaryInterceptors), owned...)
	}
}

// WithStreamInterceptors appends client interceptors for streaming gRPC calls.
// Ordering, slice ownership, nil validation and concurrency requirements match
// WithUnaryInterceptors. An interceptor runs when a stream is created, including
// replacement streams. It does not run once per operation on a shared v1 stream.
// Wrap grpc.ClientStream to observe SendMsg and RecvMsg, preserving their errors,
// cancellation and concurrent send/receive behavior.
//
// v1 subchannels have a session-owned context and do not inherit the values or
// metadata of individual cache, queue or topic calls, including calls that open
// a dedicated subchannel. v0 operation streams such as GetAll retain the call's
// context. These options do not add retry or replay behavior.
func WithStreamInterceptors(interceptors ...grpc.StreamClientInterceptor) func(*SessionOptions) {
	owned := slices.Clone(interceptors)
	return func(o *SessionOptions) {
		o.StreamInterceptors = append(slices.Clone(o.StreamInterceptors), owned...)
	}
}

func (o *SessionOptions) copyInterceptors() {
	o.UnaryInterceptors = slices.Clone(o.UnaryInterceptors)
	o.StreamInterceptors = slices.Clone(o.StreamInterceptors)
}

func (o *SessionOptions) validateInterceptors() error {
	for i, interceptor := range o.UnaryInterceptors {
		if interceptor == nil {
			return fmt.Errorf("unary interceptor %d must not be nil", i)
		}
	}
	for i, interceptor := range o.StreamInterceptors {
		if interceptor == nil {
			return fmt.Errorf("stream interceptor %d must not be nil", i)
		}
	}
	return nil
}
