/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"

	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
)

// WithExtendTrace attaches an existing W3C traceparent (version 00) and
// optional tracestate to cache operations using ctx. Pass two empty strings
// to suppress an inherited trace. Invalid input returns an error.
// Cache operations require NamedCache 12 or later. Service requests require CacheService 2.
// Older peers and gRPC ignore them. No spans are created or exported.
func WithExtendTrace(ctx context.Context, traceparent, tracestate string) (context.Context, error) {
	return extend.WithTrace(ctx, traceparent, tracestate)
}

// ExtendEventTrace returns the remote W3C parent and optional state carried
// by this entry event. A listener can use these to start its own child span.
// ok is false for missing or invalid metadata and events on other transports.
func ExtendEventTrace[K comparable, V any](event MapEvent[K, V]) (traceparent, tracestate string, ok bool) {
	e, ok := event.(*mapEvent[K, V])
	if !ok || e == nil || e.trace.Parent == "" {
		return "", "", false
	}
	return e.trace.Parent, e.trace.State, true
}
