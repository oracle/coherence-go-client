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
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc/metadata"
)

// ErrWriteBundlerClosed indicates that no more writes will be admitted.
var ErrWriteBundlerClosed = errors.New("write bundler closed")

// WriteBundler groups concurrent puts or removals without returning prior
// values. The worker sends one request at a time in admission order. A key
// cannot occur twice in one request. A failed dispatched batch can have
// partial effects and retires the bundler. No operation is retried.
type WriteBundler[K comparable, V any] struct {
	bc       *baseClient[K, V]
	size     int
	delay    time.Duration
	life     context.Context
	stop     context.CancelCauseFunc
	incoming chan *bundleWrite
}

type bundleWrite struct {
	ctx      context.Context
	dispatch mutationDispatch
	entry    *pb.Entry
	identity string
	remove   bool
	ttl      time.Duration
	headers  metadata.MD
	trace    extend.Trace
	done     chan error
}

// NewWriteBundler starts a worker for source. The delay starts with the
// first caller. A full batch, repeated key, change of operation or expiry,
// or caller-specific metadata flushes it early. A traced Extend caller gets
// a separate request. Close the worker when done.
// Qualify PutAll and InvokeAll on the deployed service before use.
// Extend bundles with a nonzero expiry require NamedCache 11 or later and
// CacheProcessors.PutAllWithExpiry on the proxy and storage members.
// After dispatch, cancellation returns ErrUncertainMutation with the
// caller's cause and leaves the shared request running for other callers.
func NewWriteBundler[K comparable, V any](source NamedMap[K, V], size int, delay time.Duration) (*WriteBundler[K, V], error) {
	if source == nil || size <= 0 || delay <= 0 {
		return nil, errors.New("write bundler requires a source, positive size and positive delay")
	}
	bc := source.getBaseClient()
	if err := bc.handleError(); err != nil {
		return nil, err
	}
	life, stop := context.WithCancelCause(context.Background())
	b := &WriteBundler[K, V]{bc: bc, size: size, delay: delay, life: life, stop: stop, incoming: make(chan *bundleWrite)}
	go b.run()
	return b, nil
}

// Close cancels the worker and pending calls without releasing the source.
// A call that already reached the server may still take effect.
func (b *WriteBundler[K, V]) Close() { b.stop(ErrWriteBundlerClosed) }

// Put uses the source cache's default expiry, subject to the PutAll
// capability checks. Call the source directly if you need the old value.
func (b *WriteBundler[K, V]) Put(ctx context.Context, key K, value V) error {
	return b.PutWithExpiry(ctx, key, value, singlePutExpiry(b.bc.cacheOpts.DefaultExpiry))
}

// PutWithExpiry supplies one whole-millisecond expiry. Zero selects the
// service default. ExpiryNever disables expiry. Different TTLs never mix.
func (b *WriteBundler[K, V]) PutWithExpiry(ctx context.Context, key K, value V, ttl time.Duration) error {
	return b.submit(ctx, key, &value, ttl)
}

// Remove removes a mapping if present. An absent key also succeeds.
func (b *WriteBundler[K, V]) Remove(ctx context.Context, key K) error {
	return b.submit(ctx, key, nil, 0)
}

func (b *WriteBundler[K, V]) submit(parent context.Context, key K, value *V, ttl time.Duration) error {
	ctx, cancel := queryContext(parent, b.bc.session)
	defer cancel()
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if err := context.Cause(b.life); err != nil {
		return err
	}
	if err := b.bc.handleError(); err != nil {
		return err
	}
	raw, err := b.bc.keySerializer.Serialize(key)
	if err != nil {
		return err
	}
	entry := &pb.Entry{Key: bytes.Clone(raw)}
	_, id, err := b.bc.viewKey(string(entry.Key))
	if err != nil {
		return err
	}
	if value != nil {
		if err = b.bc.session.checkWriteExpiry(pb1.NamedCacheRequestType_PutAll, ttl); err != nil {
			return err
		}
		data, err := b.bc.valueSerializer.Serialize(*value)
		if err != nil {
			return err
		}
		entry.Value = bytes.Clone(data)
	}
	headers, _ := metadata.FromOutgoingContext(ctx)
	req := &bundleWrite{ctx: ctx, entry: entry, identity: id, remove: value == nil, ttl: ttl, headers: headers, done: make(chan error, 1)}
	if b.bc.extend != nil {
		req.trace = extend.TraceFrom(ctx)
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-b.life.Done():
		return context.Cause(b.life)
	case b.incoming <- req:
	}
	select {
	case <-ctx.Done():
		return req.abandon(context.Cause(ctx))
	case <-b.life.Done():
		return req.abandon(context.Cause(b.life))
	case err := <-req.done:
		return err
	}
}

// The worker and a departing caller compete for inclusion in the batch.
// Once included, stopping the wait cannot stop a shared mutation.
func (r *bundleWrite) abandon(cause error) error {
	select {
	case err := <-r.done:
		return err
	default:
		return r.dispatch.finish(cause)
	}
}

// An unbuffered channel bounds admission while a previous RPC is pending.
// A duplicate starts the next batch, even when its bytes have a different
// equivalent JSON string spelling.
func (b *WriteBundler[K, V]) run() {
	var next *bundleWrite
	for b.life.Err() == nil {
		first := next
		if first == nil {
			select {
			case first = <-b.incoming:
			case <-b.life.Done():
				return
			}
		}
		if first.ctx.Err() != nil {
			next = nil
			continue
		}
		batch, later := b.collect(first)
		next = later
		err, dispatched := b.flush(batch)
		for _, r := range batch {
			if r.ctx.Err() == nil && b.life.Err() == nil {
				r.done <- err
			}
		}
		if err != nil && dispatched {
			// A queued or later caller did not participate in the failure.
			b.Close()
			return
		}
	}
}

func (b *WriteBundler[K, V]) collect(first *bundleWrite) ([]*bundleWrite, *bundleWrite) {
	batch := []*bundleWrite{first}
	if b.size == 1 || first.headers != nil || first.trace.Parent != "" {
		return batch, nil
	}
	timer := time.NewTimer(b.delay)
	defer timer.Stop()
	seen := map[string]bool{first.identity: true}
	for len(batch) < b.size {
		select {
		case <-b.life.Done():
			return batch, nil
		case <-timer.C:
			return batch, nil
		case <-first.ctx.Done():
			return batch, nil
		case r := <-b.incoming:
			if r.ctx.Err() != nil {
				continue
			}
			if r.headers != nil || r.trace.Parent != "" || r.remove != first.remove || r.ttl != first.ttl || seen[r.identity] {
				return batch, r
			}
			seen[r.identity] = true
			batch = append(batch, r)
		}
	}
	return batch, nil
}

func (b *WriteBundler[K, V]) flush(batch []*bundleWrite) (error, bool) {
	first := batch[0]
	ctx, cancel := queryContext(b.life, b.bc.session)
	defer cancel()
	if first.headers != nil {
		ctx = metadata.NewOutgoingContext(ctx, first.headers)
	}
	if first.trace.Parent != "" {
		ctx = first.trace.Context(ctx)
	}
	if err := b.bc.ensureEntryConnection(ctx); err != nil {
		return err, false
	}
	var agent preparedProcessor
	if first.remove {
		var err error
		agent, err = b.bc.session.serializeProcessor(processors.Nop().AndThen(processors.ConditionalRemove(filters.Always(), false)))
		if err != nil {
			return err, false
		}
	} else if err := b.bc.session.checkWriteExpiry(pb1.NamedCacheRequestType_PutAll, first.ttl); err != nil {
		return err, false
	}
	// A fence can block, as can acquiring an Extend connection. Claim each
	// surviving caller only after those waits. Keep the exact same frames
	// for routing, invalidation and response validation.
	fenced := make([][]byte, len(batch))
	for i, r := range batch {
		fenced[i] = r.entry.Key
	}
	defer b.bc.session.fenceNear(b.bc.name, fenced...)()

	var entries []*pb.Entry
	var pending map[string]bool
	if first.remove {
		pending = make(map[string]bool, len(batch))
	}
	claim := func() error {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if err := b.bc.handleError(); err != nil {
			return err
		}
		for _, r := range batch {
			if r.ctx.Err() != nil || !r.dispatch.begin() {
				continue
			}
			entries = append(entries, r.entry)
			if first.remove {
				pending[r.identity] = true
			}
		}
		return nil
	}
	var err error
	if h := b.bc.extend; h != nil {
		var results []extend.Pair
		results, err = h.WriteBundle(ctx, first.ttl.Milliseconds(), agent.frame, func() ([]extend.Pair, error) {
			if e := claim(); e != nil {
				return nil, e
			}
			rows := make([]extend.Pair, len(entries))
			for i, r := range entries {
				rows[i] = extend.Pair{Key: r.Key, Value: r.Value}
			}
			return rows, nil
		})
		err = extendError(err)
		if err == nil && first.remove {
			accept := b.removalResult(pending, agent)
			for _, row := range results {
				if err = accept(row.Key, row.Value); err != nil {
					break
				}
			}
		}
	} else {
		if err = claim(); err != nil || len(entries) == 0 {
			return err, false
		}
		if first.remove {
			keys := make([][]byte, len(entries))
			for i, r := range entries {
				keys[i] = r.Key
			}
			err = b.bc.streamInvokeAll(ctx, agent.frame, keys, nil, b.removalResult(pending, agent))
		} else {
			err = b.bc.putAllEncoded(ctx, entries, first.ttl)
		}
	}
	if first.remove {
		if err == nil && len(pending) != 0 {
			err = errors.Join(ErrUncertainMutation, errors.New("incomplete bundled removal results"))
		}
		if err != nil && len(pending) < len(entries) && !errors.Is(err, ErrUncertainMutation) {
			err = errors.Join(ErrUncertainMutation, err)
		}
	}
	return err, len(entries) > 0
}

// ConditionalRemove alone omits successful rows. The composite gives one
// explicit [true, null] per target, including absent keys.
func (b *WriteBundler[K, V]) removalResult(pending map[string]bool, agent preparedProcessor) func([]byte, []byte) error {
	decode := invocationDecoder[[]any](b.bc.session, agent)
	return func(key, value []byte) error {
		_, id, err := b.bc.viewKey(string(key))
		if err != nil {
			return errors.Join(ErrUncertainMutation, err)
		}
		if !pending[id] {
			return errors.Join(ErrUncertainMutation, errors.New("unexpected or duplicate bundled removal result"))
		}
		result, err := decode(value)
		if err != nil {
			return errors.Join(ErrUncertainMutation, err)
		}
		if result == nil || len(*result) != 2 || (*result)[0] != true || (*result)[1] != nil {
			return errors.Join(ErrUncertainMutation, errors.New("invalid bundled removal result"))
		}
		delete(pending, id)
		return nil
	}
}
