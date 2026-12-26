/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"errors"
	"sync"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

type listenerAction int

const (
	addFull listenerAction = iota
	addLite
	removeListener

	maxPendingEvents = 256
)

var errListenerOverflow = errors.New("too many map events before listener acknowledgement")

// Both protocols share the same local subscription state. The receiver must
// be able to route events while a caller waits for the proxy to acknowledge.
type listenerRegistry[K comparable, V any] struct {
	changes    chan struct{}
	mu         sync.Mutex
	keys       map[K]*listenerGroup[K, V]
	filters    map[filters.Filter]*listenerGroup[K, V]
	byID       map[int64]*listenerGroup[K, V]
	flow       *listenerFlow
	deliveries []listenerDelivery[K, V] // protected by flow.mu
}

// All handles on a v1 stream share a receiver. A callback on one handle
// may register a listener on another. Apply backpressure only while no
// listener operation needs the receiver to reach a reply behind the events.
// The separate pre-acknowledgement buffer always has a hard limit.
type listenerFlow struct {
	mu      sync.Mutex
	space   *sync.Cond
	changes int
}

func (f *listenerFlow) beginChange() {
	f.mu.Lock()
	f.changes++
	if f.space != nil {
		f.space.Broadcast()
	}
	f.mu.Unlock()
}

func (f *listenerFlow) endChange() {
	f.mu.Lock()
	f.changes--
	f.mu.Unlock()
}

func (r *listenerRegistry[K, V]) waitForSpace() {
	f := r.flow
	f.mu.Lock()
	defer f.mu.Unlock()
	for f.changes == 0 && len(r.deliveries) >= maxPendingEvents {
		if f.space == nil {
			f.space = sync.NewCond(&f.mu)
		}
		f.space.Wait()
	}
}

type listenerGroup[K comparable, V any] struct {
	key, filter []byte
	filterID    int64
	listeners   map[MapListener[K, V]]struct{}
	lite        bool
	pending     *pendingListener[K, V]
}

type pendingListener[K comparable, V any] struct {
	cancel context.CancelCauseFunc
	events []mapEvent[K, V]
}

func newListenerRegistry[K comparable, V any](session *Session) *listenerRegistry[K, V] {
	r := &listenerRegistry[K, V]{
		changes: make(chan struct{}, 1),
		keys:    make(map[K]*listenerGroup[K, V]),
		filters: make(map[filters.Filter]*listenerGroup[K, V]),
		byID:    make(map[int64]*listenerGroup[K, V]),
	}
	r.flow = &session.listenerFlow
	if session.GetProtocolVersion() == 0 {
		// v0 has a dedicated event stream per handle.
		r.flow = &listenerFlow{}
	}
	return r
}

// A key is present even when it has the zero value. A nil key selects a
// filter, which stays indexed by the caller's original filter instance.
func (bc *baseClient[K, V]) changeListener(ctx context.Context, listener MapListener[K, V], key *K, filter filters.Filter, action listenerAction) error {
	r := bc.listeners
	if filters.IsQueryOnly(filter) {
		return errors.New("InKeySetFilter cannot be used as a listener predicate")
	}
	if filter == nil {
		filter = defaultFilter
	}
	ctx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	// Serialize changes per handle, independently of the dispatch lock.
	var compensating bool
	select {
	case r.changes <- struct{}{}:
		r.flow.beginChange()
		defer func() {
			if !compensating {
				r.flow.endChange()
				<-r.changes
			}
		}()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	requestCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	group, lite, err := bc.prepareListener(listener, key, filter, action, stop)
	if err != nil || group == nil {
		return err
	}

	subscribe := action != removeListener
	// Both Java proxies support an in-place upgrade from lite to full.
	// Leave existing subscribers active during an upgrade or removal.
	op, err := bc.sendListener(group, listener, subscribe, lite)
	if err == nil {
		err = op.wait(requestCtx)
	}
	empty, err := bc.finishListener(requestCtx, group, listener, key, filter, subscribe, lite, err)
	if op != nil && err != nil && requestCtx.Err() != nil && (empty || !subscribe) {
		// Cancellation doesn't tell us whether the server applied the change.
		// Restore the previous state before a retry can see old key events
		// (which carry no registration ID). Don't hold up the canceled caller.
		// Send before a failed constructor can remove the cache ID.
		undo, sendErr := bc.sendListener(group, listener, !subscribe, lite)
		if sendErr != nil {
			return errors.Join(err, sendErr)
		}
		compensating = true
		go func() {
			defer func() { <-r.changes }()
			defer r.flow.endChange()
			cleanupCtx, cancel := context.WithTimeout(context.Background(), bc.session.GetRequestTimeout())
			defer cancel()
			if cleanupErr := undo.wait(cleanupCtx); cleanupErr != nil {
				logMessage(WARNING, "unable to restore listener on %s: %v", bc.name, cleanupErr)
			}
		}()
	}
	return err
}

// prepareListener returns a group only when the proxy needs to see a
// change. The change token excludes other writers. The receiver reads the
// routing tables under mu, including while the wire request is in flight.
func (bc *baseClient[K, V]) prepareListener(listener MapListener[K, V], key *K, filter filters.Filter, action listenerAction, stop context.CancelCauseFunc) (*listenerGroup[K, V], bool, error) {
	r := bc.listeners
	group := r.filters[filter]
	var encodedKey []byte
	if key != nil && bc.format == "pof" {
		// Validate before indexing. An interface key can contain a slice
		// or a record whose identity would change on the wire.
		var err error
		encodedKey, err = bc.keySerializer.Serialize(*key)
		if err != nil {
			return nil, false, err
		}
	}
	if key != nil {
		group = r.keys[*key]
		if group != nil && encodedKey != nil && !bytes.Equal(group.key, encodedKey) {
			return nil, false, errors.New("listener key encoding changed")
		}
	}
	if group == nil {
		if action == removeListener {
			return nil, false, nil
		}
		var err error
		group, err = bc.newListenerGroup(key, encodedKey, filter)
		if err != nil {
			return nil, false, err
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	_, active := group.listeners[listener]
	if action == removeListener {
		if !active || len(group.listeners) > 1 {
			delete(group.listeners, listener)
			return nil, false, nil
		}
		return group, group.lite, nil
	}

	lite := action == addLite
	if len(group.listeners) == 0 {
		if key != nil {
			r.keys[*key] = group
		} else {
			r.filters[filter] = group
			r.byID[group.filterID] = group
		}
	} else if lite || !group.lite {
		// Lite is a hint. Keep a full wire subscription until the last
		// removal to avoid a gap while switching payload modes.
		group.listeners[listener] = struct{}{}
		return nil, false, nil
	}
	if !active {
		group.pending = &pendingListener[K, V]{cancel: stop}
	}
	return group, lite, nil
}

// finishListener commits the acknowledged change, or discards just the
// pending member. A failed upgrade or removal preserves existing members.
func (bc *baseClient[K, V]) finishListener(ctx context.Context, group *listenerGroup[K, V], listener MapListener[K, V], key *K, filter filters.Filter, subscribe, lite bool, err error) (bool, error) {
	r := bc.listeners
	r.mu.Lock()
	pending := group.pending
	group.pending = nil
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}
	var early *listenerDelivery[K, V]
	if err == nil {
		if subscribe {
			group.listeners[listener] = struct{}{}
			group.lite = lite
			if pending != nil && len(pending.events) > 0 {
				early = &listenerDelivery[K, V]{listeners: []MapListener[K, V]{listener}, events: pending.events}
				if !bc.isNearCacheListener(listener) {
					r.enqueue(*early)
					early = nil
				}
			}
		} else {
			delete(group.listeners, listener)
		}
	}
	empty := len(group.listeners) == 0
	if empty {
		if key != nil {
			delete(r.keys, *key)
		} else {
			delete(r.filters, filter)
			delete(r.byID, group.filterID)
		}
	}
	r.mu.Unlock()

	// Finish internal near-cache initialization before publishing the handle.
	if early != nil {
		early.dispatch()
	}
	return empty, err
}

func (bc *baseClient[K, V]) newListenerGroup(key *K, encodedKey []byte, filter filters.Filter) (*listenerGroup[K, V], error) {
	group := &listenerGroup[K, V]{listeners: make(map[MapListener[K, V]]struct{})}
	var err error
	if key != nil {
		group.key = encodedKey
		if encodedKey == nil {
			group.key, err = bc.keySerializer.Serialize(*key)
		}
	} else {
		switch filter.(type) {
		case filters.MapEventFilter, *filters.MapEventFilter:
		default:
			filter = filters.NewEventFilterFromFilter(filter)
		}
		group.filterID = nextFilterID()
		group.filter, err = bc.session.genericSerializer.Serialize(filter)
	}
	return group, err
}

// SetSynchronous is sent to the proxy. User callbacks must still be able to
// issue requests on the stream that delivered the event. Only the internal
// near-cache listener performs local maintenance inline on the receive loop.
func (bc *baseClient[K, V]) isNearCacheListener(listener MapListener[K, V]) bool {
	return bc.nearCacheListener != nil && listener == bc.nearCacheListener.listener
}

// A delivery owns the listener snapshot taken by the receiver. Keep typed
// event data in the queue and perform the interface conversion in the worker.
type listenerDelivery[K comparable, V any] struct {
	listeners []MapListener[K, V]
	events    []mapEvent[K, V]
}

func (d listenerDelivery[K, V]) dispatch() {
	for i := range d.events {
		for _, listener := range d.listeners {
			// Values are lazily deserialized. Give each callback its own view.
			event := d.events[i]
			listener.dispatch(&event)
		}
	}
}

// Queue callbacks in arrival order so a callback can issue a listener
// request on the same stream. Only run a worker while there is work.
func (r *listenerRegistry[K, V]) enqueue(delivery listenerDelivery[K, V]) {
	f := r.flow
	f.mu.Lock()
	defer f.mu.Unlock()
	r.deliveries = append(r.deliveries, delivery)
	if len(r.deliveries) == 1 {
		go r.drain()
	}
}

func (r *listenerRegistry[K, V]) drain() {
	f := r.flow
	f.mu.Lock()
	for len(r.deliveries) != 0 {
		next := r.deliveries[0]
		f.mu.Unlock()
		next.dispatch()
		f.mu.Lock()
		r.deliveries[0] = listenerDelivery[K, V]{}
		r.deliveries = r.deliveries[1:]
		if f.space != nil && len(r.deliveries) == maxPendingEvents-1 {
			f.space.Broadcast()
		}
	}
	r.deliveries = nil
	f.mu.Unlock()
}

func (bc *baseClient[K, V]) dispatchMapEvent(event *mapEvent[K, V], ids []int64) {
	key, err := event.Key()
	if err != nil {
		logMessage(WARNING, "unable to deserialize map event key: %v", err)
	}
	r := bc.listeners
	r.waitForSpace()
	r.mu.Lock()
	var async []MapListener[K, V]
	var nearCache MapListener[K, V]
	collect := func(group *listenerGroup[K, V]) {
		if group == nil {
			return
		}
		if pending := group.pending; pending != nil {
			if len(pending.events) == maxPendingEvents {
				pending.cancel(errListenerOverflow)
			} else {
				pending.events = append(pending.events, *event)
			}
		}
		for listener := range group.listeners {
			if bc.isNearCacheListener(listener) {
				nearCache = listener
			} else {
				async = append(async, listener)
			}
		}
	}
	if key != nil {
		collect(r.keys[*key])
	}
	for _, id := range ids {
		collect(r.byID[id])
	}
	if len(async) != 0 {
		r.enqueue(listenerDelivery[K, V]{listeners: async, events: []mapEvent[K, V]{*event}})
	}
	r.mu.Unlock()
	if nearCache != nil {
		nearCache.dispatch(event)
	}
}

// The receiver publishes its terminal error before closing done. A reply
// already delivered on this stream takes precedence over a following EOF.
type listenerStream struct {
	done chan struct{}
	err  error
}

func newListenerStream() listenerStream {
	return listenerStream{done: make(chan struct{})}
}

// A successful send transfers ownership of the response route to the waiter.
type pendingAck struct {
	stream  *listenerStream
	ack     <-chan error
	cleanup func()
}

func (op *pendingAck) wait(ctx context.Context) error {
	defer op.cleanup()
	select {
	case err := <-op.ack:
		return err
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-op.stream.done:
		select {
		case err := <-op.ack:
			return err
		default:
			return op.stream.err
		}
	}
}

func (bc *baseClient[K, V]) sendListener(group *listenerGroup[K, V], listener MapListener[K, V], subscribe, lite bool) (*pendingAck, error) {
	if bc.getProtocolVersion() == 0 {
		return bc.eventManager.sendListener(group, subscribe, lite)
	}
	return bc.session.v1StreamManagerCache.sendListener(bc.name, subscribe, ensureKeyOrFilterGrpcV1(group.key, group.filter), lite, listener.IsSynchronous(), listener.IsPriming(), group.filterID)
}

// The constructor holds session.mapMutex until this cleanup finishes.
func (bc *baseClient[K, V]) rollbackListenerSetup() {
	if bc.eventManager != nil {
		bc.eventManager.close()
	} else if bc.session.maps[bc.name] == nil && bc.session.caches[bc.name] == nil {
		bc.session.cacheIDMap.Remove(bc.name)
	}
}
