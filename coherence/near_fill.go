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
	"time"
	"unicode/utf8"
)

// Bound speculative entries, including invalidated requests which have not
// finished yet. A saturated handle still reads through to the server.
const maxNearFills = 256

// One token per admitted miss. Keep the original response frame through
// completion so a mutable bulk row can be handed to the caller immediately.
// Only scalar values are copied from the decoded result. Events and
// overlapping misses revoke an older token by removing or replacing it.
// Pointer identity avoids a permanent version table for nonresident keys.
type nearFill[V any] struct {
	expiresAt time.Time // ListenNone starts aging before dispatch
	load      *readerLoad
	stream    *listenerStream
	keySize   int
	frame     []byte
	value     *V
}

// Lookup and reservation form one critical section with change events.
// No local lock is held during serialization, an RPC or a channel send.
func (bc *baseClient[K, V]) lookupNear(stream *listenerStream, key K) (hit *V, fill *nearFill[V]) {
	hit, fill, _ = bc.reserveNear(stream, key, nil)
	return hit, fill
}

// Only individual reader gets share a load. Bulk reads keep independent
// tokens so no provisional row becomes visible before the batch completes.
func (bc *baseClient[K, V]) reserveNear(stream *listenerStream, key K, life context.Context) (hit *V, fill *nearFill[V], owner bool) {
	if stream == nil {
		return nil, nil, false
	}
	cache := bc.nearCache
	var entry *localCacheEntry[K, V]
	bc.withNearCache(stream, func() {
		if m := cache.reader; m != nil {
			m.group.mu.Lock()
			defer m.group.mu.Unlock()
			if m.blocked(key) {
				return
			}
		}
		cache.Lock()
		defer cache.Unlock()
		if cache.disabled {
			return
		}
		entry = cache.getLocked(key)
		if entry != nil {
			return
		}
		if active := cache.fills[key]; life != nil && active != nil && active.load != nil && active.stream == stream && (active.expiresAt.IsZero() || time.Now().Before(active.expiresAt)) {
			active.load.waiters++
			fill = active
			return
		}
		if cache.activeFills >= maxNearFills {
			delete(cache.fills, key)
			cache.unwatchIdle(key)
			return
		}
		fill = &nearFill[V]{stream: stream}
		if cache.options.InvalidationStrategy == ListenNone {
			fill.expiresAt = time.Now().Add(cache.options.TTL)
		}
		if life != nil {
			ctx, cancel := context.WithTimeout(life, bc.session.GetRequestTimeout())
			fill.load = &readerLoad{ctx: ctx, cancel: cancel, done: make(chan struct{}), waiters: 1}
		}
		owner = true
		cache.fills[key] = fill
		cache.activeFills++
	})
	return cache.read(entry), fill, owner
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
		if fill.expiresAt.IsZero() {
			cache.putLocked(key, fill.value, fill.frame, fill.keySize, cache.options.TTL)
		} else if time.Now().Before(fill.expiresAt) {
			cache.putUntilLocked(key, fill.value, fill.frame, fill.keySize, fill.expiresAt)
		}
	}
	cache.unwatchIdle(key)
}

// Preserve ListenAll's refresh of resident entries, but revoke a pending
// read even when this key is not resident. An omitted or null value evicts.
func (l *localCacheImpl[K, V]) change(key K, value *V, frame []byte) {
	if !reflect.ValueOf(key).Comparable() {
		l.Clear()
		return
	}
	if value == nil {
		l.evict(key)
		return
	}
	l.Lock()
	defer l.Unlock()
	delete(l.fills, key)
	l.expireEntries()
	if l.data[key] != nil {
		l.putLocked(key, value, frame, 0, l.options.TTL)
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

// jsonReadKeys returns one frame per distinct key, even when bypassing
// the front. Use the same Go key an incoming event would decode for hits
// and fills. A nil local slice means the batch must bypass the front.
func (bc *baseClient[K, V]) jsonReadKeys(keys []K, cache bool) ([]K, [][]byte, error) {
	seen := make(encodedKeySet, len(keys))
	frames := make([][]byte, 0, len(keys))
	var local []K
	if cache {
		local = make([]K, 0, len(keys))
	}
	for _, key := range keys {
		frame, err := bc.keySerializer.Serialize(key)
		if err != nil {
			return nil, nil, err
		}
		if _, ok := seen[string(frame)]; ok {
			continue
		}
		seen[string(frame)] = struct{}{}
		frames = append(frames, frame)
		if local == nil {
			continue
		}
		if reflect.TypeFor[K]().Kind() == reflect.Interface {
			// An int and a float64 can address the same JSON number.
			decoded, err := bc.keySerializer.Deserialize(frame)
			if err != nil {
				return nil, nil, err
			}
			key = *decoded
		} else if !bc.stableNearKey(key) {
			local = nil
			continue
		}
		local = append(local, key)
	}
	return local, frames, nil
}

func (bc *baseClient[K, V]) prepareNearBatch(stream *listenerStream, keys []K) (nearBatch[K, V], [][]byte, error) {
	var batch nearBatch[K, V]
	// Validate the whole batch before consulting a front. POF rejects
	// repeated frames, while JSON reads coalesce by encoded identity.
	var frames [][]byte
	var err error
	if bc.format == "pof" {
		frames, err = serializeKeys(bc.keySerializer, keys)
	} else {
		keys, frames, err = bc.jsonReadKeys(keys, stream != nil)
	}
	if err != nil || stream == nil || keys == nil {
		return batch, frames, err
	}
	batch.hits = make(map[K]*V)
	batch.pending = make(map[K]*nearFill[V])
	batch.fills = make(map[K]*nearFill[V])
	misses := make([][]byte, 0, len(keys))
	for i, key := range keys {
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
		misses = append(misses, frames[i])
	}
	return batch, misses, nil
}

func (b nearBatch[K, V]) stage(key K, value *V, frame []byte, keySize int) error {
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
		f.frame = frame
		f.keySize = keySize
	}
	return nil
}

func (b nearBatch[K, V]) finish(ctx context.Context, bc *baseClient[K, V], success bool) {
	for k, f := range b.fills {
		bc.finishNear(ctx, k, f, success)
	}
}
