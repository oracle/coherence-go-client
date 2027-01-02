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
	"time"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
)

// ErrCacheStreamOverflow means that the consumer fell behind the v1 receiver.
// Already accepted rows precede this error. A mutation may have taken effect.
var ErrCacheStreamOverflow = errors.New("v1 cache response backlog exceeded")

const (
	maxCacheRows       = 16 * 1024
	maxCacheBytes      = 16 << 20
	cacheDrainInterval = 100 * time.Millisecond
)

// The subchannel has one receiver. Backpressure must have a time limit
// because a consumer can itself be waiting for another response.
type cacheInbox struct {
	mu                      sync.Mutex
	ready                   chan struct{}
	rows                    []*pb.NamedCacheResponse
	bytes                   int
	drained                 chan struct{}
	targetRows, targetBytes int
	finished                bool
	err                     error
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
		q.finish(resp.failure(fmt.Sprintf(errorFormat, *resp.err)))
	case resp.complete:
		q.finish(nil)
	case resp.namedCacheResponse == nil:
		q.finish(errors.New("missing named cache response"))
	default:
		n := proto.Size(resp.namedCacheResponse)
		if !q.reserve(n) {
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

// The transport can outpace a healthy consumer over a long query. Allow
// one bounded drain interval for a batch, not a renewed timeout per row.
// Only the receiver calls reserve. Neither lock is held during the wait.
func (q *cacheInbox) reserve(n int) bool {
	if n > maxCacheBytes {
		return false
	}
	if len(q.rows) < maxCacheRows && n <= maxCacheBytes-q.bytes {
		return true
	}
	q.targetRows = len(q.rows) - max(1, min(256, len(q.rows)/4))
	q.targetBytes = maxCacheBytes - n
	drained := make(chan struct{})
	q.drained = drained
	q.mu.Unlock()
	select {
	case <-drained:
	case <-time.After(cacheDrainInterval):
	}
	q.mu.Lock()
	q.drained = nil
	return !q.finished && len(q.rows) <= q.targetRows && q.bytes <= q.targetBytes
}

func (q *cacheInbox) releaseDrain() {
	if q.drained != nil {
		close(q.drained)
		q.drained = nil
	}
}

func (q *cacheInbox) retire() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.finished = true
	q.rows = nil
	q.bytes = 0
	q.releaseDrain()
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
	if q.drained != nil && len(q.rows) <= q.targetRows && q.bytes <= q.targetBytes {
		q.releaseDrain()
	}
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
