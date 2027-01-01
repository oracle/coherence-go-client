/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// ErrNearReaderClosed indicates that the reader or its source was retired.
var ErrNearReaderClosed = errors.New("near reader closed")

// NearReaderStats reports just one reader. Bypasses are excluded from hits
// and misses. Invalidations count resident removals, excluding TTL and pruning.
type NearReaderStats interface {
	CacheStats
	GetCacheBypasses() int64
	GetCacheInvalidations() int64
}

type readerStats struct {
	CacheStats
	bypasses, invalidations atomic.Int64
}

func (s *readerStats) GetCacheBypasses() int64      { return s.bypasses.Load() }
func (s *readerStats) GetCacheInvalidations() int64 { return s.invalidations.Load() }
func (s *readerStats) ResetStats() {
	s.CacheStats.ResetStats()
	s.bypasses.Store(0)
	s.invalidations.Store(0)
}

// NearReader is a read-only, independently bounded cache of values. Write
// through the source map or cache. Close the reader when finished.
type NearReader[K comparable, V any] struct {
	client *baseClient[K, V]
	life   context.Context
	detach func()
	stats  readerStats
}

// NewNearReader opens a typed reader on a map or cache. The default is
// 1,000 entries with a one-minute local TTL. Explicit options must specify
// an entry or byte limit and ListenAllInvalidate, ListenPresent, ListenAuto
// or ListenNone. The context bounds opening and listener acknowledgement only.
//
// ListenNone is for immutable or versioned keys. It requires a local TTL
// of at least 256 ms, measured from fill reservation. A reader can serve
// stale data after a peer write, deletion or server expiry until this local
// deadline. Writes through the same session still fence reader fills.
func NewNearReader[K comparable, V any](ctx context.Context, source NamedMap[K, V], options ...NearCacheOptions) (*NearReader[K, V], error) {
	return openNearReader[K, V, V](ctx, source, false, options)
}

// NewEncodedNearReader opens an independent POF reader with the source's
// typed keys. Each value is an owned frame, including a stored POF null.
// Options and lifetime follow [NewNearReader].
func NewEncodedNearReader[K comparable, V any](ctx context.Context, source NamedMap[K, V], options ...NearCacheOptions) (*NearReader[K, pof.RawValue], error) {
	return openNearReader[K, V, pof.RawValue](ctx, source, true, options)
}

func openNearReader[K comparable, V, R any](ctx context.Context, source NamedMap[K, V], encoded bool, options []NearCacheOptions) (*NearReader[K, R], error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if source == nil {
		return nil, errors.New("a near reader requires a source")
	}
	owner := source.getBaseClient()
	if encoded && owner.format != "pof" {
		return nil, errors.New("encoded near readers require a POF session")
	}
	opt := NearCacheOptions{HighUnits: 1000, TTL: time.Minute, InvalidationStrategy: ListenAllInvalidate}
	if len(options) > 1 {
		return nil, errors.New("expected at most one near reader configuration")
	}
	if len(options) == 1 {
		opt = options[0]
	}
	if opt.InvalidationStrategy == ListenAll {
		return nil, errors.New("near readers do not support ListenAll")
	}
	if err := validateNearCache(&opt, true); err != nil {
		return nil, err
	}

	if owner.extend != nil && (opt.InvalidationStrategy.present() || opt.InvalidationStrategy == ListenNone) {
		if err := owner.openLifecycleWatch(ctx); err != nil {
			return nil, err
		}
	}
	// Share the existing connection and recovery gate. Never publish a
	// second handle in the session or consult the source's own front.
	bc := &baseClient[K, R]{session: owner.session, name: owner.name, client: owner.client, extend: owner.extend,
		sessionOpts: owner.sessionOpts, format: owner.format, keySerializer: owner.keySerializer,
		valueSerializer: sessionSerializer[R](owner.session), listeners: &listenerRegistry[K, R]{set: owner.listeners.set}}
	bc.initNearCache(&opt)
	cache := bc.nearCache
	life, cancel := context.WithCancel(context.Background())
	reader := &NearReader[K, R]{client: bc, life: life}
	reader.stats.CacheStats = cache
	g := &owner.readers
	member := &readerMember[K]{group: g, stats: &reader.stats, clear: cache.Clear,
		evict:  func(k K) { cache.evict(k) },
		retire: func() { bc.released.Store(true); cancel(); cache.disable() }}
	cache.reader = member
	if opt.InvalidationStrategy != ListenNone {
		listener := &readerListener[K, V]{NewMapListener[K, V]().OnAny(func(e MapEvent[K, V]) {
			key, err := e.Key()
			if err != nil || key == nil || !reflect.ValueOf(*key).Comparable() {
				cache.disable()
				return
			}
			cache.evict(*key)
		})}
		listener.SetSynchronous()
		if opt.InvalidationStrategy.present() {
			cache.present = owner.presentKeys(listener)
		} else {
			if err := owner.changeListener(ctx, listener, nil, nil, addLite); err != nil {
				cancel()
				return nil, err
			}
			reader.detach = func() { owner.detachReader(listener) }
		}
	}
	g.mu.Lock()
	if g.members == nil {
		g.members = make(map[*readerMember[K]]struct{})
	}
	member.opened, member.joining = g.sequence, g.writes
	g.members[member] = struct{}{}
	active := owner.listenerActive() && !owner.session.IsClosed()
	g.mu.Unlock()
	if !active || context.Cause(ctx) != nil {
		reader.Close()
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		return nil, ErrNearReaderClosed
	}
	return reader, nil
}

// Stats returns live statistics. Closing leaves counters readable.
func (r *NearReader[K, V]) Stats() NearReaderStats { return &r.stats }

// Closed reports whether the reader or its backing handle has been retired.
func (r *NearReader[K, V]) Closed() bool { return r.life.Err() != nil || r.client.session.IsClosed() }

// Close cancels this reader's pending work and releases its entries. Other
// readers, the backing handle and its public listeners remain available.
// It is safe to call Close repeatedly, including during listener recovery.
func (r *NearReader[K, V]) Close() {
	member := r.client.nearCache.reader
	g := member.group
	g.mu.Lock()
	_, active := g.members[member]
	if active {
		delete(g.members, member)
		member.retire()
	}
	g.mu.Unlock()
	if active && r.detach != nil {
		r.detach()
	}
}

func (r *NearReader[K, V]) readContext(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := queryContext(parent, r.client.session)
	stop := context.AfterFunc(r.life, cancel)
	return ctx, func() { stop(); cancel() }
}

func (r *NearReader[K, V]) readError(ctx context.Context, err error) error {
	if r.Closed() {
		return ErrNearReaderClosed
	}
	if context.Cause(ctx) != nil {
		return context.Cause(ctx)
	}
	return err
}

// Get returns nil for absence or a typed null.
func (r *NearReader[K, V]) Get(ctx context.Context, key K) (*V, error) {
	v, _, err := r.Lookup(ctx, key)
	return v, err
}

// GetOrDefault returns def only for an absent mapping. A typed null yields
// nil. A caller's default is never shared with another reader or cached.
func (r *NearReader[K, V]) GetOrDefault(ctx context.Context, key K, def V) (*V, error) {
	v, found, err := r.Lookup(ctx, key)
	if err == nil && !found {
		return &def, nil
	}
	return v, err
}

// Each interested caller has its own context. Only the last departure
// cancels a shared load. An event removes the fill token immediately, so
// later reads cannot join an invalidated load. Share only the response bytes.
type readerLoad struct {
	done    chan struct{}
	ctx     context.Context
	cancel  context.CancelFunc
	waiters int
	present bool
	err     error
}

// Lookup returns the value and presence from one read. A typed null is
// present with a nil value. Encoded readers return its original frame.
func (r *NearReader[K, V]) Lookup(parent context.Context, key K) (*V, bool, error) {
	ctx, cancel := r.readContext(parent)
	defer cancel()
	if err := r.readError(ctx, nil); err != nil {
		return nil, false, err
	}
	bc := r.client
	stream := bc.nearGeneration()
	if err := r.readError(ctx, bc.ensureEntryConnection(ctx)); err != nil {
		return nil, false, err
	}
	data, err := bc.keySerializer.Serialize(key)
	if err != nil {
		return nil, false, err
	}
	if !bc.stableNearKey(key) {
		stream = nil
	}
	hit, fill, owner := bc.reserveNear(stream, key, r.life)
	if hit != nil {
		bc.nearCache.registerHit()
		if err = r.readError(ctx, nil); err != nil {
			return nil, false, err
		}
		return hit, true, nil
	}
	if fill == nil {
		r.stats.bypasses.Add(1)
		result, err := bc.getRemote(ctx, data)
		if err = r.readError(ctx, err); err != nil {
			return nil, false, err
		}
		if !result.Present {
			return nil, false, nil
		}
		return bc.decodeLookup(result.Value)
	}
	bc.nearCache.registerMiss()
	load := fill.load
	if owner {
		go bc.loadNear(key, data, fill)
	}
	select {
	case <-ctx.Done():
		l := bc.nearCache
		l.Lock()
		load.waiters--
		if load.waiters == 0 {
			if l.fills[key] == fill {
				delete(l.fills, key)
				l.unwatchIdle(key)
			}
			load.cancel()
		}
		l.Unlock()
		return nil, false, r.readError(ctx, context.Cause(ctx))
	case <-load.done:
		if err = r.readError(ctx, load.err); err != nil {
			return nil, false, err
		}
		if !load.present {
			return nil, false, nil
		}
		if owner {
			return fill.value, true, nil
		}
		return bc.decodeLookup(fill.frame)
	}
}

func (bc *baseClient[K, V]) decodeLookup(frame []byte) (*V, bool, error) {
	v, err := bc.valueSerializer.Deserialize(frame)
	if err != nil {
		return nil, false, err
	}
	return v, true, nil
}

func (bc *baseClient[K, V]) loadNear(key K, data []byte, fill *nearFill[V]) {
	load := fill.load
	defer close(load.done)
	defer load.cancel()
	if err := bc.nearCache.watchFill(load.ctx, key, fill); err != nil {
		load.err = err
		bc.finishNear(load.ctx, key, fill, false)
		return
	}
	start := time.Now()
	result, err := bc.getRemote(load.ctx, data)
	bc.nearCache.registerMissesNanos(time.Since(start).Nanoseconds())
	if err == nil && result.Present {
		load.present = true
		fill.frame, fill.keySize = result.Value, len(data)
		fill.value, err = bc.valueSerializer.Deserialize(result.Value)
	}
	load.err = err
	bc.finishNear(load.ctx, key, fill, err == nil)
}

// GetAll returns an unordered, detached batch of present entries after
// successful completion. Missing keys are omitted and typed nulls have
// nil value pointers. A failed batch admits no rows.
func (r *NearReader[K, V]) GetAll(parent context.Context, keys []K) ([]Entry[K, *V], error) {
	ctx, cancel := r.readContext(parent)
	defer cancel()
	if err := r.readError(ctx, nil); err != nil {
		return nil, err
	}
	bc := r.client
	stream := bc.nearGeneration()
	if err := r.readError(ctx, bc.ensureEntryConnection(ctx)); err != nil {
		return nil, err
	}
	batch, frames, err := bc.prepareNearBatch(stream, keys)
	success := false
	defer func() { batch.finish(ctx, bc, success) }()
	if err != nil {
		return nil, err
	}
	bypass := len(frames) - len(batch.fills)
	r.stats.bypasses.Add(int64(bypass))
	rows := make([]Entry[K, *V], 0, len(keys))
	for key, value := range batch.hits {
		rows = append(rows, Entry[K, *V]{Key: key, Value: value})
	}
	if len(frames) > 0 {
		start := time.Now()
		err = bc.fetchNearBatch(ctx, frames, batch, func(k *K, v *V) error {
			rows = append(rows, Entry[K, *V]{Key: *k, Value: v})
			return nil
		})
		if len(batch.fills) > 0 {
			bc.nearCache.registerMissesNanos(time.Since(start).Nanoseconds())
		}
	}
	if err = r.readError(ctx, err); err != nil {
		return nil, err
	}
	success = true
	return rows, nil
}
