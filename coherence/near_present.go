/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"time"
)

func (s InvalidationStrategyType) present() bool {
	return s == ListenPresent || s == ListenAuto
}

// The local cache lock protects all fields. A nil transition means the
// key has an acknowledged listener. Other callers wait only for that key.
// Both reader formats use the typed backing handle's subscription groups.
type presentKeys[K comparable] struct {
	add      func(context.Context, K) error
	remove   func(K)
	watches  map[K]chan struct{}
	retiring []K
	timer    *time.Timer
}

func (bc *baseClient[K, V]) presentKeys(listener MapListener[K, V]) *presentKeys[K] {
	return &presentKeys[K]{
		watches: make(map[K]chan struct{}),
		add: func(ctx context.Context, key K) error {
			return bc.changeListener(ctx, listener, &key, nil, addLite)
		},
		remove: func(key K) {
			set := bc.listeners.set
			set.changes <- struct{}{}
			defer func() { <-set.changes }()
			bc.detachMaintenance(listener, &key)
		},
	}
}

// Reserve a fill before registration, but start its RPC only after the
// ACK. An event, write or recovery can revoke the reservation at any time.
// Never wait for the wire while holding a cache or recovery lock.
func (l *localCacheImpl[K, V]) watchFill(ctx context.Context, key K, fill *nearFill[V]) error {
	p := l.present
	if p == nil || fill == nil {
		return nil
	}
	for {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		l.Lock()
		if l.fills[key] != fill {
			l.Unlock()
			return nil
		}
		if wait, ok := p.watches[key]; ok {
			l.Unlock()
			if wait == nil {
				return nil
			}
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-wait:
				continue
			}
		}
		// A slow proxy must not accumulate unbounded retired key state.
		// Read through without admission until removals catch up.
		if len(p.watches)-len(l.data) >= maxNearFills {
			delete(l.fills, key)
			l.Unlock()
			return nil
		}
		wait := make(chan struct{})
		p.watches[key] = wait
		l.Unlock()
		err := p.add(ctx, key)
		l.Lock()
		if err != nil {
			delete(p.watches, key)
		} else {
			p.watches[key] = nil
			l.unwatchIdle(key)
		}
		close(wait)
		l.Unlock()
		return err
	}
}

// Called under the cache lock. Serialize removals off the gRPC receiver
// so an invalidation cannot deadlock waiting for its own unsubscribe ACK.
func (l *localCacheImpl[K, V]) unwatchIdle(key K) {
	p := l.present
	if p == nil || l.data[key] != nil || l.fills[key] != nil {
		return
	}
	if wait, ok := p.watches[key]; !ok || wait != nil {
		return
	}
	p.watches[key] = make(chan struct{})
	p.retiring = append(p.retiring, key)
	if len(p.retiring) == 1 {
		go l.retireWatches()
	}
}

func (l *localCacheImpl[K, V]) retireWatches() {
	p := l.present
	l.Lock()
	defer l.Unlock()
	for len(p.retiring) > 0 {
		key := p.retiring[0]
		l.Unlock()
		p.remove(key)
		l.Lock()
		close(p.watches[key])
		delete(p.watches, key)
		var zero K
		p.retiring[0] = zero
		p.retiring = p.retiring[1:]
	}
	p.retiring = nil
}

// The usual cache expires lazily. Present-key listeners need a wakeup
// even when the application never reads another entry.
func (l *localCacheImpl[K, V]) scheduleExpiry() {
	p := l.present
	if p == nil || len(l.expiries) == 0 || p.timer != nil {
		return
	}
	p.timer = time.AfterFunc(time.Until(l.expiries[0].expiresAt), func() {
		l.Lock()
		defer l.Unlock()
		p.timer = nil
		l.expireEntries()
		l.scheduleExpiry()
	})
}
