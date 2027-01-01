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
	entry    *pb.Entry
	identity string
	remove   bool
	ttl      time.Duration
	headers  metadata.MD
	done     chan error
}

// NewWriteBundler starts a worker for source. The delay starts with the
// first caller. A full batch, repeated key, change of operation or expiry,
// or caller-specific metadata flushes it early. Close the worker when done.
// Qualify PutAll and InvokeAll on the deployed service before use.
func NewWriteBundler[K comparable, V any](source NamedMap[K, V], size int, delay time.Duration) (*WriteBundler[K, V], error) {
	if source == nil || size <= 0 || delay <= 0 {
		return nil, errors.New("write bundler requires a source, positive size and positive delay")
	}
	bc := source.getBaseClient()
	if bc.extend != nil {
		return nil, ErrUnsupportedOperation
	}
	if !bc.listenerActive() {
		return nil, ErrReleased
	}
	if bc.session.IsClosed() {
		return nil, ErrClosed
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
	if !b.bc.listenerActive() {
		return ErrReleased
	}
	raw, err := b.bc.keySerializer.Serialize(key)
	if err != nil {
		return err
	}
	_, id, err := b.bc.viewKey(string(raw))
	if err != nil {
		return err
	}
	entry := &pb.Entry{Key: bytes.Clone(raw)}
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
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-b.life.Done():
		return context.Cause(b.life)
	case b.incoming <- req:
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-b.life.Done():
		// Preserve a terminal error already delivered by the dispatched batch.
		select {
		case err := <-req.done:
			return err
		default:
			return context.Cause(b.life)
		}
	case err := <-req.done:
		return err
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
		if closed := context.Cause(b.life); closed != nil {
			err = closed
		}
		for _, r := range batch {
			if cause := context.Cause(r.ctx); cause != nil {
				r.done <- cause
			} else {
				r.done <- err
			}
		}
		if err != nil && dispatched {
			b.stop(errors.Join(ErrWriteBundlerClosed, err))
			return
		}
	}
}

func (b *WriteBundler[K, V]) collect(first *bundleWrite) ([]*bundleWrite, *bundleWrite) {
	batch := []*bundleWrite{first}
	if b.size == 1 || first.headers != nil {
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
			if r.headers != nil || r.remove != first.remove || r.ttl != first.ttl || seen[r.identity] {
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
	if err := b.bc.ensureClientConnectionContext(ctx); err != nil {
		return err, false
	}
	if !first.remove {
		if err := b.bc.session.checkWriteExpiry(pb1.NamedCacheRequestType_PutAll, first.ttl); err != nil {
			return err, false
		}
	}
	// Installing fences can wait for other readers. Recheck every caller
	// after that wait and freeze the surviving group for dispatch.
	fenced := make([][]byte, len(batch))
	for i, r := range batch {
		fenced[i] = r.entry.Key
	}
	defer b.bc.session.fenceNear(b.bc.name, fenced...)()
	if err := context.Cause(ctx); err != nil {
		return err, false
	}
	if !b.bc.listenerActive() {
		return ErrReleased, false
	}
	keys := make([][]byte, 0, len(batch))
	entries := make([]*pb.Entry, 0, len(batch))
	for _, r := range batch {
		if r.ctx.Err() == nil {
			keys = append(keys, r.entry.Key)
			entries = append(entries, r.entry)
		}
	}
	if len(keys) == 0 {
		return nil, false
	}
	if first.remove {
		return b.removeAll(ctx, keys), true
	}
	return b.bc.putAllEncoded(ctx, entries, first.ttl), true
}

// ConditionalRemove alone omits successful rows. Require one explicit
// composite result per key, including absent keys. Even a clean early EOF
// must not be reported as a complete removal.
func (b *WriteBundler[K, V]) removeAll(ctx context.Context, keys [][]byte) error {
	agent, err := b.bc.session.serializeControl(processors.Nop().AndThen(processors.ConditionalRemove(filters.Always(), false)))
	if err != nil {
		return err
	}
	pending := make(map[string]bool, len(keys))
	for _, key := range keys {
		_, id, err := b.bc.viewKey(string(key))
		if err != nil {
			return err
		}
		pending[id] = true
	}
	decode := processorDecoder[[]any](b.bc.session)
	err = b.bc.streamInvokeAll(ctx, agent, keys, nil, func(key, value []byte) error {
		_, id, err := b.bc.viewKey(string(key))
		if err != nil {
			return err
		}
		if !pending[id] {
			return errors.New("unexpected or duplicate bundled removal result")
		}
		result, err := decode(value)
		if err != nil {
			return err
		}
		if result == nil || len(*result) != 2 || (*result)[0] != true || (*result)[1] != nil {
			return errors.New("invalid bundled removal result")
		}
		delete(pending, id)
		return nil
	})
	if err != nil {
		return err
	}
	if len(pending) != 0 {
		return errors.New("incomplete bundled removal results")
	}
	return nil
}
