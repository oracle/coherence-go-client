/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"reflect"
	"unicode/utf8"
)

// Bound speculative entries, including invalidated requests which have not
// finished yet. A saturated handle still reads through to the server.
const maxNearFills = 256

// One token per admitted miss. Only the reader sets value. Events and
// overlapping misses revoke an older token by removing or replacing it.
// Pointer identity avoids a permanent version table for nonresident keys.
type nearFill[V any] struct {
	stream    *listenerStream
	wireBytes int64
	value     *V
}

// Lookup and reservation form one critical section with change events.
// No local lock is held during serialization, an RPC or a channel send.
func (bc *baseClient[K, V]) lookupNear(stream *listenerStream, key K) (hit *V, fill *nearFill[V]) {
	bc.withNearCache(stream, func() {
		cache := bc.nearCache
		cache.Lock()
		defer cache.Unlock()
		if cache.disabled {
			return
		}
		hit = cache.getLocked(key)
		if hit != nil {
			return
		}
		if cache.activeFills >= maxNearFills {
			delete(cache.fills, key)
			return
		}
		fill = &nearFill[V]{stream: stream}
		cache.fills[key] = fill
		cache.activeFills++
	})
	return
}

// Every reservation returns its slot, even after a cancellation, failed
// decode, replacement or gap. Only the current owner may remove a token.
func (bc *baseClient[K, V]) finishNear(ctx context.Context, key K, fill *nearFill[V], success bool) {
	if fill == nil {
		return
	}
	r := bc.listeners.set.recovery
	r.mu.Lock()
	defer r.mu.Unlock()
	cache := bc.nearCache
	cache.Lock()
	defer cache.Unlock()
	cache.activeFills--
	if cache.fills[key] != fill {
		return
	}
	delete(cache.fills, key)
	if success && fill.value != nil && ctx.Err() == nil && bc.listenerActive() && r.stream == fill.stream && r.availableLocked() {
		cache.putLocked(key, *fill.value, cache.options.TTL, fill.wireBytes)
	}
}

// Preserve ListenAll's refresh of resident entries, but revoke a pending
// read even when this key is not resident. An omitted or null value evicts.
func (l *localCacheImpl[K, V]) change(key K, value *V) {
	if !reflect.ValueOf(key).Comparable() {
		l.Clear()
		return
	}
	l.Lock()
	defer l.Unlock()
	if value == nil {
		l.removeLocked(key)
		return
	}
	delete(l.fills, key)
	if l.getLocked(key) != nil {
		l.putLocked(key, *value, l.options.TTL, 0)
	}
}

// The event must decode to the same Go map key as the original read.
// Bypass local storage for unstable identities such as pointers or an
// interface whose numeric type changes on a JSON round trip.
func (bc *baseClient[K, V]) stableNearKey(key K) bool {
	switch v := any(key).(type) {
	case string:
		return utf8.ValidString(v)
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		if reflect.TypeFor[K]().Kind() != reflect.Interface {
			return true
		}
	}
	if !reflect.ValueOf(key).Comparable() {
		return false
	}
	data, err := bc.keySerializer.Serialize(key)
	if err != nil {
		return false
	}
	decoded, err := bc.keySerializer.Deserialize(data)
	return err == nil && decoded != nil && reflect.ValueOf(*decoded).Comparable() && *decoded == key
}

// Only the fill tokens retain candidate values. A key whose token is nil
// still belongs to the request, but bypasses admission at capacity.
type nearBatch[K comparable, V any] struct {
	hits    map[K]*V
	pending map[K]*nearFill[V]
	fills   map[K]*nearFill[V]
}

func (bc *baseClient[K, V]) prepareNearBatch(stream *listenerStream, keys []K) (nearBatch[K, V], []K) {
	var batch nearBatch[K, V]
	if stream == nil {
		return batch, keys
	}
	for _, key := range keys {
		if !bc.stableNearKey(key) {
			return batch, keys
		}
	}
	batch.hits = make(map[K]*V)
	batch.pending = make(map[K]*nearFill[V])
	batch.fills = make(map[K]*nearFill[V])
	misses := make([]K, 0, len(keys))
	for _, key := range keys {
		if _, seen := batch.pending[key]; seen || batch.hits[key] != nil {
			continue
		}
		hit, fill := bc.lookupNear(stream, key)
		if hit != nil {
			batch.hits[key] = hit
			bc.nearCache.registerHit()
			continue
		}
		if fill != nil {
			bc.nearCache.registerMiss()
			batch.fills[key] = fill
		}
		batch.pending[key] = fill
		misses = append(misses, key)
	}
	return batch, misses
}

func (b nearBatch[K, V]) stage(key K, value *V, wireBytes int64) error {
	if !reflect.ValueOf(key).Comparable() {
		return errors.New("invalid GetAll key")
	}
	f, ok := b.pending[key]
	if !ok {
		return errors.New("duplicate or unexpected GetAll key")
	}
	delete(b.pending, key)
	if f != nil {
		f.value = value
		f.wireBytes = wireBytes
	}
	return nil
}

func (b nearBatch[K, V]) finish(ctx context.Context, bc *baseClient[K, V], success bool) {
	for k, f := range b.fills {
		bc.finishNear(ctx, k, f, success)
	}
}
