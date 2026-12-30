/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"sync"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
)

// ErrCacheStreamOverflow means that the consumer fell behind the v1 receiver.
// Already accepted rows precede this error. A mutation may have taken effect.
var ErrCacheStreamOverflow = errors.New("v1 cache response backlog exceeded")

const (
	maxCacheRows  = 16 * 1024
	maxCacheBytes = 16 << 20
)

// The subchannel has one receiver. It must never wait for a consumer, which
// may itself be waiting on another request on that same subchannel.
type cacheInbox struct {
	mu       sync.Mutex
	ready    chan struct{}
	rows     []*pb.NamedCacheResponse
	bytes    int
	finished bool
	err      error
}

func newCacheInbox() *cacheInbox {
	return &cacheInbox{ready: make(chan struct{}, 1)}
}

// Keep only the decoded envelopes. The terminal uses no row capacity and
// the first terminal wins, including when a stream closes after Complete.
func (q *cacheInbox) push(resp *responseMessage) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.finished {
		return
	}
	switch {
	case resp.err != nil:
		q.finish(fmt.Errorf(errorFormat, *resp.err))
	case resp.complete:
		q.finish(nil)
	case resp.namedCacheResponse == nil:
		q.finish(errors.New("missing named cache response"))
	default:
		n := proto.Size(resp.namedCacheResponse)
		if len(q.rows) >= maxCacheRows || n > maxCacheBytes-q.bytes {
			q.finish(ErrCacheStreamOverflow)
			return
		}
		q.rows = append(q.rows, resp.namedCacheResponse)
		q.bytes += n
		if len(q.rows) == 1 {
			q.signal()
		}
	}
}

func (q *cacheInbox) signal() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

// Caller holds mu.
func (q *cacheInbox) finish(err error) {
	if !q.finished {
		q.finished, q.err = true, err
		q.signal()
	}
}

func (q *cacheInbox) take() (*pb.NamedCacheResponse, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.rows) == 0 {
		return nil, q.finished, q.err
	}
	r := q.rows[0]
	q.bytes -= proto.Size(r)
	q.rows[0] = nil
	q.rows = q.rows[1:]
	return r, false, nil
}

func (r proxyRequestChannel) next(ctx context.Context, kind pb.NamedCacheRequestType) (*pb.NamedCacheResponse, error) {
	for {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		if row, done, err := r.inbox.take(); row != nil || done {
			return row, err
		}
		var failure error
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-r.inbox.ready:
			continue
		case failure = <-r.sendErr:
		case <-r.stream.done:
			failure = fmt.Errorf("%s interrupted before completion: %w: %w", kind, ErrListenerUnavailable, r.stream.err)
		}
		r.inbox.mu.Lock()
		r.inbox.finish(failure)
		r.inbox.mu.Unlock()
	}
}
