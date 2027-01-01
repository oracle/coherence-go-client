/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"sync"
)

// Each backing handle owns its readers, even when a map and cache share
// the same v1 subscription. The value types of the readers can differ.
type readerGroup[K comparable] struct {
	mu          sync.Mutex
	members     map[*readerMember[K]]struct{}
	sequence    uint64
	writes, all int
	blocked     map[K]int
}

type readerMember[K comparable] struct {
	group         *readerGroup[K]
	stats         *readerStats
	opened        uint64
	joining       int
	evict         func(K)
	clear, retire func()
}

func (g *readerGroup[K]) active() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.members) > 0
}

// Call under the recovery lock, before taking the local cache lock.
func (m *readerMember[K]) blocked(key K) bool {
	return m.joining != 0 || m.group.all != 0 || m.group.blocked[key] != 0
}

func (g *readerGroup[K]) reset(terminal bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for m := range g.members {
		if terminal {
			delete(g.members, m)
			m.retire()
		} else {
			m.clear()
		}
	}
}

func (g *readerGroup[K]) invalidateLocked(keys []K) {
	for m := range g.members {
		if len(keys) == 0 {
			m.clear()
		} else {
			for _, key := range keys {
				m.evict(key)
			}
		}
	}
}

// Account for a mutation even when no reader exists yet. A reader that
// opens mid-write bypasses until exactly the already active writes settle.
// Subsequent writes fence their own keys independently. Bound the additional
// key state and fall back to the whole front for large or unknown scopes.
func (g *readerGroup[K]) begin(keys []K) (uint64, []K) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.sequence++
	g.writes++
	if len(keys)+len(g.blocked) > maxNearFills {
		keys = nil
	}
	if len(keys) == 0 {
		g.all++
	} else {
		if g.blocked == nil {
			g.blocked = make(map[K]int)
		}
		for _, key := range keys {
			g.blocked[key]++
		}
	}
	g.invalidateLocked(keys)
	return g.sequence, keys
}

func (g *readerGroup[K]) finish(id uint64, keys []K) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.writes--
	if len(keys) == 0 {
		g.all--
	} else {
		for _, key := range keys {
			g.blocked[key]--
			if g.blocked[key] == 0 {
				delete(g.blocked, key)
			}
		}
	}
	for m := range g.members {
		if id <= m.opened {
			m.joining--
		}
	}
	g.invalidateLocked(keys)
}

// Readers are synchronous maintenance listeners. They use the source's
// key decoder and never touch event values, even on a shared full route.
type readerListener[K comparable, V any] struct{ MapListener[K, V] }

func (bc *baseClient[K, V]) readerKeys(raw [][]byte) []K {
	if len(raw) == 0 || len(raw) > maxNearFills || !bc.readers.active() {
		return nil
	}
	keys := make([]K, 0, len(raw))
	for _, b := range raw {
		k, err := bc.keySerializer.Deserialize(b)
		if err != nil || k == nil || !bc.stableNearKey(*k) {
			return nil
		}
		keys = append(keys, *k)
	}
	return keys
}

func (bc *baseClient[K, V]) beginNearWrite(raw [][]byte) func() {
	keys := bc.readerKeys(raw)
	g := &bc.readers
	id, keys := g.begin(keys)
	bc.evictHandle(raw)
	return func() {
		g.finish(id, keys)
		bc.evictHandle(raw)
	}
}

// A closed reader never needs rollback. Forget its registration locally
// even on an ambiguous unsubscribe, then recover surviving routes. Do not
// block Close behind an outstanding subscription or a restore ACK.
func (bc *baseClient[K, V]) detachReader(listener MapListener[K, V]) {
	set := bc.listeners.set
	detach := func() {
		defer func() { <-set.changes }()
		bc.detachMaintenance(listener, nil)
	}
	select {
	case set.changes <- struct{}{}:
		detach()
	default:
		go func() { set.changes <- struct{}{}; detach() }()
	}
}

// Caller owns the subscription change token. Always forget the local
// maintenance route. A failed unsubscribe recovers surviving routes.
func (bc *baseClient[K, V]) detachMaintenance(listener MapListener[K, V], key *K) {
	set := bc.listeners.set
	if !bc.listenerActive() || bc.session.IsClosed() {
		return
	}
	// Use the exact group retained at registration. An application POF
	// writer may now fail or be unavailable during asynchronous cleanup.
	r := bc.listeners
	r.mu.Lock()
	group := r.filters[defaultFilter]
	if key != nil {
		group = r.keys[*key]
	}
	if group == nil {
		r.mu.Unlock()
		return
	}
	if _, active := group.listeners[listenerOwner{group, listener, defaultFilter}]; !active {
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()
	wire := set.routes[group.selector()]
	var err error
	if wire != nil && len(wire.owners) == 1 && set.recovery.available() {
		ctx, cancel := context.WithTimeout(context.Background(), bc.session.GetRequestTimeout())
		defer cancel()
		if bc.extend != nil {
			err = bc.changeExtend(ctx, group, wire, wire.installed, false)
		} else {
			var op *pendingAck
			op, err = bc.sendListener(ctx, group, wire.installed, false)
			if err == nil {
				err = op.wait(ctx)
			}
		}
	}
	_, _ = bc.finishListener(context.Background(), group, listener, key, defaultFilter, false, listenerFlags{}, nil)
	if err != nil {
		set.recovery.disconnect()
	}
}
