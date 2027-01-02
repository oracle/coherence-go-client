/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"

	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
)

// A stream identity is never reused. The last receive and its callbacks
// have returned before the recovery worker can start a new generation.
func watchStream(ctx context.Context, h *extend.Handle, receive func(extend.Event), lost func(error)) (*extend.Watch, *listenerStream, error) {
	stream := newListenerStream()
	w, err := h.Watch(ctx, receive, func(err error) {
		stream.err = err
		if lost != nil {
			lost(err)
		}
		close(stream.done)
	})
	if err != nil {
		return nil, nil, err
	}
	return w, &stream, nil
}

func (bc *baseClient[K, V]) receiveExtend(e extend.Event) {
	if !bc.listenerActive() || bc.session.IsClosed() {
		return
	}
	switch {
	case e.Truncated:
		bc.generateMapLifecycleEvent(bc.extendSource, Truncated)
	case e.Destroyed:
		bc.extendSource.retireDestroyed()
	default:
		event := &mapEvent[K, V]{
			trace: e.Trace, source: bc.extendSource, eventType: listenerEventType(e.ID, e.Priming, e.Synthetic),
			transformed: e.Transformed, hasExpiry: true, isExpired: e.Expired,
			isPriming: e.Priming, isSynthetic: e.Synthetic,
			keyBytes: &e.Key, newValueBytes: &e.New, oldValueBytes: &e.Old,
		}
		bc.dispatchMapEvent(event, e.Filters)
	}
}

// The change token serializes watch creation with restoration and removal.
func (bc *baseClient[K, V]) ensureWatch(ctx context.Context) error {
	if bc.extendWatch != nil {
		return nil
	}
	w, stream, err := watchStream(ctx, bc.extend, bc.receiveExtend, nil)
	if err != nil {
		return extendError(err)
	}
	bc.extendWatch = w
	bc.listeners.set.recovery.start(bc.session, stream, w.Close, bc)
	return nil
}

func (nc *NamedCacheClient[K, V]) watchLifecycle() {
	ctx, cancel := context.WithTimeout(context.Background(), nc.session.GetRequestTimeout())
	defer cancel()
	if err := nc.openLifecycleWatch(ctx); err != nil {
		logMessage(WARNING, "unable to open Extend lifecycle stream: %v", err)
	}
}

func (bc *baseClient[K, V]) openLifecycleWatch(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case bc.listeners.set.changes <- struct{}{}:
		defer func() { <-bc.listeners.set.changes }()
	}
	if err := bc.ensureEntryConnection(ctx); err != nil {
		return err
	}
	return bc.ensureWatch(ctx)
}

func (bc *baseClient[K, V]) changeExtend(ctx context.Context, g *listenerGroup[K, V], wire *subscription, flags listenerFlags, add bool) error {
	if err := bc.ensureWatch(ctx); err != nil {
		return err
	}
	upgrade := add && wire != nil && wire.installed.lite && !flags.lite
	if wire == nil || !add && len(wire.owners) == 1 || upgrade {
		if err := bc.extendWatch.Change(ctx, g.key, g.filter, g.filterID, add, flags.lite, false); err != nil {
			return err
		}
		if upgrade {
			wire.installed.lite = false
		}
	}
	if add && flags.priming {
		bc.listeners.set.refreshing.Store(wire)
		defer bc.listeners.set.refreshing.Store(nil)
		if err := bc.primeExtend(ctx, g.key); err != nil {
			bc.listeners.set.recovery.disconnect()
			return err
		}
	}
	if !bc.listenerActive() {
		return ErrReleased
	}
	if !bc.listeners.set.recovery.available() {
		return ErrListenerUnavailable
	}
	return nil
}

func (bc *baseClient[K, V]) primeExtend(ctx context.Context, key []byte) error {
	event, err := bc.extend.Prime(ctx, key)
	if err != nil {
		return err
	}
	bc.receiveExtend(event)
	return nil
}

func (bc *baseClient[K, V]) restoreExtend(ctx context.Context) (*listenerStream, context.CancelFunc, error) {
	w, stream, err := watchStream(ctx, bc.extend, bc.receiveExtend, nil)
	if err != nil {
		return nil, nil, err
	}
	bc.extendWatch = w
	for _, route := range bc.listeners.set.routes {
		route.restoreFlags()
		err = w.Change(ctx, route.key, route.filter, route.filterID, true, route.installed.lite, false)
		if err == nil && route.installed.priming {
			err = bc.primeExtend(ctx, route.key)
		}
		if err != nil {
			return stream, w.Close, err
		}
	}
	return stream, w.Close, nil
}

func (nc *NamedCacheClient[K, V]) retireDestroyed() {
	s := nc.session
	s.clientMutex.Lock()
	if nc.released.Load() {
		s.clientMutex.Unlock()
		return
	}
	nc.extend.Deactivate()
	nc.destroyed.Store(true)
	nc.released.Store(true)
	if s.caches[nc.name] == nc {
		delete(s.caches, nc.name)
	}
	s.clientMutex.Unlock()
	nc.listeners.set.recovery.stop()
	nc.listenerGap()
	nc.generateMapLifecycleEvent(nc, Destroyed)
}

func (nc *NamedCacheClient[K, V]) destroyExtend(ctx context.Context) error {
	ctx, cancel := nc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	if err := nc.ensureEntryConnection(ctx); err != nil {
		return err
	}
	defer nc.session.fenceNear(nc.name)()
	if err := nc.extend.Destroy(ctx); err != nil {
		return extendError(err)
	}
	nc.retireDestroyed()
	return nil
}
