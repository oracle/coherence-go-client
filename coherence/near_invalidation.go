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

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func (bc *baseClient[K, V]) subscribeNearCache() error {
	cache := bc.nearCache
	bc.nearCacheListener = NewMapListener[K, V]().OnAny(func(e MapEvent[K, V]) {
		if err := processNearCacheEvent(cache, e); err != nil {
			logMessage(WARNING, "near cache event for %s: %v", bc.name, err)
		}
	})
	bc.nearCacheListener.SetSynchronous()
	if cache.options.InvalidationStrategy.present() {
		cache.present = bc.presentKeys(bc.nearCacheListener)
		return nil
	}
	action := addFull
	if cache.invalidates() {
		action = addLite
	}
	err := bc.changeListener(context.Background(), bc.nearCacheListener, nil, nil, action)
	if err == nil && bc.session.IsClosed() {
		return ErrClosed
	}
	return err
}

func (l *localCacheImpl[K, V]) invalidates() bool {
	return l != nil && l.options.InvalidationStrategy != ListenAll
}

func (l *localCacheImpl[K, V]) framedCharge() bool {
	return l.invalidates() || l.valueSerializer.Format() == "pof"
}

func (l *localCacheImpl[K, V]) refreshesPOF() bool {
	return l != nil && !l.invalidates() && l.valueSerializer.Format() == "pof"
}

// A key that cannot be identified makes subsequent invalidation unreliable.
// Bypass this near cache until the caller releases and reacquires the handle.
func (l *localCacheImpl[K, V]) disable() {
	l.Lock()
	defer l.Unlock()
	l.disabled = true
	l.clearLocked()
}

// Apply lifecycle changes before notifying application listeners.
func (bc *baseClient[K, V]) nearLifecycle(event MapLifecycleEventType) {
	switch event {
	case Truncated:
		bc.readers.reset(false)
	case Destroyed, Released:
		bc.readers.reset(true)
	}
	if bc.nearCache == nil {
		return
	}
	switch event {
	case Truncated:
		bc.nearCache.Clear()
	case Destroyed, Released:
		bc.nearCache.disable()
	}
}

func processNearCacheEvent[K comparable, V any](l *localCacheImpl[K, V], e MapEvent[K, V]) error {
	key, err := e.Key()
	if err != nil || key == nil || !reflect.ValueOf(*key).Comparable() {
		if l.framedCharge() {
			l.disable()
		} else {
			l.Clear()
		}
		if err == nil {
			err = errors.New("missing or unusable event key")
		}
		return err
	}
	// A shared subscription can be upgraded to full by a public listener.
	// Ignore the payload in invalidate mode even when one was supplied.
	var value *V
	var frame []byte
	if !l.invalidates() && (e.Type() == EntryInserted || e.Type() == EntryUpdated) {
		if l.refreshesPOF() {
			event, ok := e.(*mapEvent[K, V])
			if !ok || event.keyBytes == nil || event.newValueBytes == nil || event.transformed {
				l.evict(*key)
				return nil
			}
			return l.refreshFrame(*key, len(*event.keyBytes), *event.newValueBytes)
		}
		value, err = e.NewValue()
		if event, ok := e.(*mapEvent[K, V]); ok && event.newValueBytes != nil {
			frame = *event.newValueBytes
		}
		if err != nil {
			value = nil
		}
	}
	l.change(*key, value, frame)
	return err
}

// Never admit a cold key from an event, including one racing with a miss.
// A typed null removes the resident. RawValue keeps the actual null frame.
func (l *localCacheImpl[K, V]) refreshFrame(key K, keySize int, frame []byte) error {
	l.Lock()
	defer l.Unlock()
	delete(l.fills, key)
	l.expireEntries()
	prev := l.data[key]
	if prev == nil {
		return nil
	}
	if limit := l.options.HighUnitsMemory; limit > 0 && int64(keySize)+int64(len(frame)) > limit {
		l.unlink(prev)
		return nil
	}
	if len(frame) == 0 || (string(frame) == "\x15\x64" && reflect.TypeFor[V]() != reflect.TypeFor[pof.RawValue]()) {
		l.unlink(prev)
		return nil
	}
	// Validate the envelope and structure without calling a registered
	// reader. A later type mismatch evicts this exact entry on the read.
	if _, err := pof.NewRawValue(frame); err != nil {
		l.unlink(prev)
		return err
	}
	l.putLocked(key, nil, frame, keySize, l.options.TTL)
	return nil
}

// A session can have both a NamedMap and a NamedCache for the same name,
// with different Go key types. Use the actual serialized request keys.
// An empty selection (including filter processors) has unbounded scope.
type nearInvalidator interface {
	usesInvalidation() bool
	beginNearWrite(keys [][]byte) func()
	invalidateNear(keys [][]byte)
}

func (bc *baseClient[K, V]) usesInvalidation() bool {
	return bc.listenerActive() && (bc.nearCache.invalidates() || bc.readers.active())
}

func (bc *baseClient[K, V]) invalidateNear(keys [][]byte) {
	bc.invalidateHandle(keys)
	if bc.readers.active() {
		decoded := bc.readerKeys(keys)
		bc.readers.mu.Lock()
		bc.readers.invalidateLocked(decoded)
		bc.readers.mu.Unlock()
	}
}

func (bc *baseClient[K, V]) invalidateHandle(keys [][]byte) {
	l := bc.nearCache
	if l.invalidates() {
		bc.evictHandle(keys)
	}
}

// Local writes fence refresh fronts too. Only server events may refresh a
// resident; an acknowledgement carries no authoritative replacement value.
func (bc *baseClient[K, V]) evictHandle(keys [][]byte) {
	l := bc.nearCache
	if l == nil || !bc.listenerActive() {
		return
	}
	if len(keys) == 0 {
		l.Clear()
		return
	}
	for _, raw := range keys {
		key, err := bc.keySerializer.Deserialize(raw)
		if err != nil || key == nil || !reflect.ValueOf(*key).Comparable() {
			l.Clear()
			return
		}
		l.evict(*key)
	}
}

// Snapshot both eligible handles. A late response must not invalidate a
// replacement created under the same name after a release or destroy.
type nearTargets [2]nearInvalidator

func (s *Session) nearTargets(name string) (targets nearTargets) {
	s.clientMutex.RLock()
	defer s.clientMutex.RUnlock()
	for i, client := range [2]any{s.maps[name], s.caches[name]} {
		if target, ok := client.(nearInvalidator); ok {
			targets[i] = target
		}
	}
	return targets
}

func (targets nearTargets) evict(keys ...[]byte) {
	for _, target := range targets {
		if target != nil {
			target.invalidateNear(keys)
		}
	}
}

// Evict before dispatch and again when the request finishes, including
// timeouts or failed conditions. A read can have started during the RPC.
func (targets nearTargets) fence(keys ...[]byte) func() {
	if targets == (nearTargets{}) {
		return func() {}
	}
	var ends [2]func()
	for i, target := range targets {
		if target != nil {
			ends[i] = target.beginNearWrite(keys)
		}
	}
	return func() {
		for _, end := range ends {
			if end != nil {
				end()
			}
		}
	}
}

func (s *Session) fenceNear(name string, keys ...[]byte) func() {
	return s.nearTargets(name).fence(keys...)
}
