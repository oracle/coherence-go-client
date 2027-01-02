/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	"google.golang.org/grpc/metadata"
)

// ErrReadBundlerClosed means the reader was closed before delivering a result.
var ErrReadBundlerClosed = errors.New("read bundler closed")

// ReadBundler coalesces concurrent Get calls into server GetAll requests.
// Reads go directly to the source service, bypassing local near caches.
// The bundler has no stored values and does not combine or replay writes.
type ReadBundler[K comparable, V any] struct {
	bc      *baseClient[K, V]
	size    int
	delay   time.Duration
	life    context.Context
	stop    context.CancelCauseFunc
	mu      sync.Mutex
	pending *readGroup
}

// NewReadBundler groups at most size concurrent callers per request. The
// first arrival starts the maximum wait. Reaching size starts the request
// immediately. Each caller's deadline includes the wait. Use a positive
// delay and size. Close the bundler when finished.
func NewReadBundler[K comparable, V any](source NamedMap[K, V], size int, delay time.Duration) (*ReadBundler[K, V], error) {
	if source == nil || size <= 0 || delay <= 0 {
		return nil, errors.New("read bundler requires a source, positive size and positive delay")
	}
	bc := source.getBaseClient()
	if err := bc.handleError(); err != nil {
		return nil, err
	}
	life, stop := context.WithCancelCause(context.Background())
	return &ReadBundler[K, V]{bc: bc, size: size, delay: delay, life: life, stop: stop}, nil
}

// Close cancels pending reads without releasing the source or its session.
func (b *ReadBundler[K, V]) Close() { b.stop(ErrReadBundlerClosed) }

type readSlot struct {
	ctx context.Context
	key string
}

type readGroup struct {
	ctx         context.Context
	cancel      context.CancelFunc
	ready, done chan struct{}
	slots       []readSlot
	live        int
	values      map[string][]byte
	err         error
}

// Get returns a detached value and a presence flag. A stored null has
// found=true even when the decoded pointer is nil. Duplicate keys
// share one wire request. Cancellation removes only this caller.
// A transport error discards the whole batch.
// Each caller decodes its own value after successful completion. A request
// with outgoing gRPC metadata or an Extend trace runs separately. Shared calls use
// session credentials, with individual contexts controlling cancellation
// and deadlines only.
func (b *ReadBundler[K, V]) Get(parent context.Context, key K) (*V, bool, error) {
	ctx, cancel := queryContext(parent, b.bc.session)
	defer cancel()
	if err := b.readError(ctx); err != nil {
		return nil, false, err
	}
	encoded, err := b.bc.keySerializer.Serialize(key)
	if err != nil {
		return nil, false, err
	}
	_, identity, err := b.bc.viewKey(string(encoded))
	if err != nil {
		return nil, false, err
	}
	if err = b.readError(ctx); err != nil {
		return nil, false, err
	}
	g := b.join(ctx, identity)
	defer b.leave(g)
	select {
	case <-ctx.Done():
		return nil, false, context.Cause(ctx)
	case <-b.life.Done():
		return nil, false, ErrReadBundlerClosed
	case <-g.done:
	}
	if err = b.readError(ctx); err != nil {
		return nil, false, err
	}
	if g.err != nil {
		return nil, false, g.err
	}
	frame, ok := g.values[identity]
	if !ok {
		return nil, false, nil
	}
	v, err := b.bc.valueSerializer.Deserialize(bytes.Clone(frame))
	if stopped := b.readError(ctx); stopped != nil {
		return nil, false, stopped
	}
	if err != nil {
		return nil, false, err
	}
	return v, true, nil
}

func (b *ReadBundler[K, V]) readError(ctx context.Context) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := context.Cause(b.life); err != nil {
		return err
	}
	return b.bc.handleError()
}

func (b *ReadBundler[K, V]) join(ctx context.Context, key string) *readGroup {
	b.mu.Lock()
	defer b.mu.Unlock()
	// Preserve request-specific metadata on its own call. In particular,
	// never send one caller's headers on another caller's behalf.
	_, private := metadata.FromOutgoingContext(ctx)
	private = private || b.bc.extend != nil && extend.TraceFrom(ctx).Parent != ""
	g := b.pending
	if g == nil || private {
		parent := b.life
		if private {
			parent = ctx
		}
		life, cancel := context.WithCancel(parent)
		g = &readGroup{ctx: life, cancel: cancel, ready: make(chan struct{}), done: make(chan struct{})}
		if !private {
			b.pending = g
		}
		go b.dispatch(g)
	}
	g.slots = append(g.slots, readSlot{ctx, key})
	g.live++
	if private || len(g.slots) == b.size {
		if b.pending == g {
			b.pending = nil
		}
		close(g.ready)
	}
	return g
}

func (b *ReadBundler[K, V]) leave(g *readGroup) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g.live--
	if g.live == 0 {
		if b.pending == g {
			b.pending = nil
		}
		g.cancel()
	}
}

func (b *ReadBundler[K, V]) dispatch(g *readGroup) {
	defer close(g.done)
	defer g.cancel()
	timer := time.NewTimer(b.delay)
	defer timer.Stop()
	select {
	case <-g.ctx.Done():
		g.err = context.Cause(g.ctx)
		return
	case <-g.ready:
	case <-timer.C:
	}
	b.mu.Lock()
	if b.pending == g {
		b.pending = nil
	}
	b.mu.Unlock()
	if g.err = b.bc.ensureEntryConnection(g.ctx); g.err != nil {
		return
	}
	keys := make([][]byte, 0, len(g.slots))
	expected := make(map[string]struct{}, len(g.slots))
	for _, slot := range g.slots {
		if _, seen := expected[slot.key]; !seen && slot.ctx.Err() == nil {
			expected[slot.key] = struct{}{}
			keys = append(keys, []byte(slot.key))
		}
	}
	if len(keys) == 0 {
		return
	}
	g.values = make(map[string][]byte, len(keys))
	g.err = b.bc.streamGetAll(g.ctx, keys, func(k, v []byte) error {
		_, identity, err := b.bc.viewKey(string(k))
		if err != nil {
			return err
		}
		if _, ok := expected[identity]; !ok || len(v) == 0 {
			return errors.New("unexpected key, duplicate row or missing value in bundled read")
		}
		delete(expected, identity)
		g.values[identity] = bytes.Clone(v)
		return nil
	})
}
