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
	"reflect"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	"github.com/oracle/coherence-go-client/v2/internal/jsonkey"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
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
	set *listenerSet
	mu  sync.Mutex
	// Keep a typed index for maintenance teardown without calling the
	// application serializer. JSON subscriptions match by frozen key bytes.
	keys            map[K]*listenerGroup[K, V]
	byJSON          map[string]*listenerGroup[K, V]
	filters         map[filters.Filter]*listenerGroup[K, V]
	byID            map[int64][]*listenerGroup[K, V]
	paused, running bool
	deliveries      []listenerDelivery[K, V]
}

// A map and a cache with the same name share one v1 server subscription
// per encoded selector. Each handle retains its own typed callback groups.
type listenerSet struct {
	destroying atomic.Bool
	refreshing atomic.Pointer[subscription]
	name       string
	changes    chan struct{}
	routes     map[selector]*subscription
	recovery   *listenerRecovery
}
type selector struct{ key, filter string }
type subscription struct {
	key, filter []byte
	filterID    int64
	installed   listenerFlags
	owners      map[listenerOwner]listenerFlags
}

// Handles with different type parameters can share a v1 subscription.
// Include the group and selector so a key and a set can overlap independently.
type listenerOwner struct {
	group, listener any
	filter          filters.Filter
}

type listenerFlags struct{ synchronous, priming, lite bool }

// Teardown uses the registration actually installed on this stream.
// A replacement stream needs only the options of surviving registrations.
func (w *subscription) restoreFlags() {
	// Full payloads stay enabled through recovery until the last owner
	// leaves, including after a public listener upgraded a near reader.
	flags := listenerFlags{lite: w.installed.lite}
	for _, owner := range w.owners {
		flags.priming = flags.priming || owner.priming
		flags.synchronous = flags.synchronous || owner.synchronous
	}
	w.installed = flags
}

func (w *subscription) change(ctx context.Context, m *streamManagerV1, name string, subscribe bool) error {
	op, err := m.sendListener(ctx, name, subscribe, ensureKeyOrFilterGrpcV1(w.key, w.filter), w.installed.lite, w.installed.synchronous, false, w.filterID)
	if err != nil {
		return err
	}
	return op.wait(ctx)
}

func (g *listenerGroup[K, V]) selector() selector {
	return selector{string(g.key), string(g.filter)}
}

type listenerGroup[K comparable, V any] struct {
	key, filter    []byte
	filterID       int64
	representative K
	lite           bool // payload mode for dedicated view streams
	listeners      map[listenerOwner]listenerFlags
	pending        *pendingListener[K, V]
}

type pendingListener[K comparable, V any] struct {
	listener MapListener[K, V]
	priming  bool
	cancel   context.CancelCauseFunc
	events   []mapEvent[K, V]
}

func newListenerRegistry[K comparable, V any](session *Session, name string) *listenerRegistry[K, V] {
	set := &listenerSet{name: name, changes: make(chan struct{}, 1), routes: make(map[selector]*subscription), recovery: &listenerRecovery{}}
	if session.GetProtocolVersion() > 0 {
		set.recovery = &session.cacheRecovery
		for _, client := range []any{session.getNamedMapClient(name), session.getNamedCacheClient(name)} {
			if other, ok := client.(listenerHandle); ok && other.listenerActive() {
				set = other.listenerState()
			}
		}
	}
	return &listenerRegistry[K, V]{
		set: set, byJSON: make(map[string]*listenerGroup[K, V]), keys: make(map[K]*listenerGroup[K, V]), filters: make(map[filters.Filter]*listenerGroup[K, V]), byID: make(map[int64][]*listenerGroup[K, V]),
	}
}

// Registration and removal must both be able to find the same identity.
// A comparable struct can contain an interface holding a slice. Checking
// the dynamic value also lets pointers to application objects work normally.
func validListenerIdentity(id any) bool {
	v := reflect.ValueOf(id)
	return !controls.Missing(id) && v.Comparable() && v.Equal(v)
}

// A key is present even when it has the zero value. A nil key selects a
// filter, which stays indexed by the caller's original filter instance.
func (bc *baseClient[K, V]) changeListener(ctx context.Context, listener MapListener[K, V], key *K, filter filters.Filter, action listenerAction) error {
	r := bc.listeners
	if !validListenerIdentity(listener) {
		return errors.New("map listener requires a non-nil, comparable identity")
	}
	if filter != nil && !validListenerIdentity(filter) {
		return errors.New("listener filter requires a non-nil, comparable identity")
	}
	if key != nil && bc.format == "json" && !reflect.ValueOf(*key).Comparable() {
		return ErrInvalidJSONKey
	}
	var selection bool
	var keys []any
	if key == nil && listener.IsPriming() {
		keys, selection = filters.PrimingKeys(filter)
		if !selection {
			return errors.New("priming requires a key or an unconditional InKeySet")
		}
	} else if filters.IsQueryOnly(filter) {
		return bc.session.queryOnlyError()
	}
	if filter == nil {
		filter = defaultFilter
	}
	ctx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	// Serialize changes for this wire subscription set, independently of dispatch.
	var compensating bool
	select {
	case r.set.changes <- struct{}{}:
		defer func() {
			if !compensating {
				<-r.set.changes
			}
		}()
	case <-ctx.Done():
		return context.Cause(ctx)
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if bc.released.Load() || bc.destroyed.Load() {
		return ErrReleased
	}
	if bc.session.IsClosed() {
		return ErrClosed
	}
	if !r.set.recovery.available() {
		return ErrListenerUnavailable
	}
	if selection {
		return bc.changePrimingSet(ctx, listener, filter, keys, action, &compensating)
	}
	return bc.changeOne(ctx, listener, key, nil, filter, action, &compensating)
}

// The caller holds the change token through the acknowledgement or undo.
func (bc *baseClient[K, V]) changeOne(ctx context.Context, listener MapListener[K, V], key *K, frame []byte, filter filters.Filter, action listenerAction, compensating *bool) error {
	r := bc.listeners
	requestCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	flags := listenerFlags{synchronous: listener.IsSynchronous(), priming: listener.IsPriming()}
	// The ordinary route must retain full values for priming owners.
	flags.lite = action == addLite && !flags.priming
	group, err := bc.prepareListener(listener, key, frame, filter, action, flags.priming, stop)
	if err != nil || group == nil {
		return err
	}
	subscribe := action != removeListener
	wire := r.set.routes[group.selector()]
	installed := flags
	if wire != nil {
		installed = wire.installed
	}
	var op *pendingAck
	send := func(opts listenerFlags) error {
		var sendErr error
		op, sendErr = bc.sendListener(requestCtx, group, opts, subscribe)
		if sendErr != nil {
			return sendErr
		}
		return op.wait(requestCtx)
	}
	if bc.extend != nil {
		err = bc.changeExtend(requestCtx, group, wire, flags, subscribe)
	} else if wire == nil || !subscribe && len(wire.owners) == 1 {
		err = send(installed)
	} else if subscribe {
		// Never prime the long-lived registration. On stock proxies that
		// would suppress the old value of subsequent ordinary updates.
		syncUpgrade := flags.synchronous && !installed.synchronous && bc.getProtocolVersion() > 0
		if (installed.lite && !flags.lite) || syncUpgrade {
			upgrade := listenerFlags{synchronous: installed.synchronous || flags.synchronous}
			err = send(upgrade)
			if err == nil {
				wire.installed.lite = false
				wire.installed.synchronous = upgrade.synchronous
			}
		}
	}
	if bc.extend == nil && subscribe && err == nil && flags.priming {
		r.set.refreshing.Store(wire)
		defer r.set.refreshing.Store(nil)
		err = bc.primeGRPC(requestCtx, group.key, flags.synchronous)
		if err == nil && !r.set.recovery.available() {
			err = ErrListenerUnavailable
		}
		if err != nil && wire == nil {
			// The primary registration succeeded, but has no committed
			// owner. Rebuild from committed routes only.
			r.set.recovery.disconnect()
		}
		op = nil // private stream closure retires a canceled prime
	}
	empty, err := bc.finishListener(requestCtx, group, listener, key, filter, subscribe, flags, err)
	if bc.extend != nil && err != nil && requestCtx.Err() != nil && bc.extendWatch != nil {
		r.set.recovery.disconnect()
	}
	if op != nil && err != nil && requestCtx.Err() != nil && subscribe && wire != nil {
		// A canceled upgrade may have changed the installed flags.
		r.set.recovery.disconnect()
	}
	if op != nil && err != nil && requestCtx.Err() != nil && ((empty && wire == nil) || !subscribe) {
		// Cancellation doesn't tell us whether the server applied the change.
		// Restore the previous state before a retry can see old key events
		// (which carry no registration ID). Don't hold up the canceled caller.
		// Capture the cache ID before a failed constructor can release it.
		undo, sendErr := bc.listenerUndo(group, installed, !subscribe)
		if sendErr != nil {
			r.set.recovery.disconnect()
			return errors.Join(err, sendErr)
		}
		*compensating = true
		go func() {
			defer func() { <-r.set.changes }()
			cleanupCtx, cancel := context.WithTimeout(context.Background(), bc.session.GetRequestTimeout())
			defer cancel()
			if cleanupErr := undo(cleanupCtx); cleanupErr != nil {
				r.set.recovery.disconnect()
				logMessage(WARNING, "unable to restore listener on %s: %v", bc.name, cleanupErr)
			}
		}()
	}
	return err
}

// The change token excludes other writers. The receiver reads the
// routing tables under mu, including while the wire request is in flight.
func (bc *baseClient[K, V]) prepareListener(listener MapListener[K, V], key *K, encodedKey []byte, filter filters.Filter, action listenerAction, priming bool, stop context.CancelCauseFunc) (*listenerGroup[K, V], error) {
	r := bc.listeners
	group := r.filters[filter]
	if key != nil {
		// Validate before indexing. An interface key can contain a slice
		// or a record whose identity would change on the wire.
		var err error
		if encodedKey == nil {
			encodedKey, err = bc.keySerializer.Serialize(*key)
		}
		if err != nil {
			return nil, err
		}
		if bc.format == "json" {
			// The retained representative must be detached from the caller.
			// Decode dynamic numbers using the same rules as incoming events.
			key, err = bc.keySerializer.Deserialize(encodedKey)
			if err != nil {
				return nil, err
			}
			if key == nil || !reflect.ValueOf(*key).Comparable() {
				return nil, ErrInvalidJSONKey
			}
			group = r.byJSON[string(encodedKey[1:])]
		} else {
			group = r.keys[*key]
		}
		if group != nil && encodedKey != nil && !bytes.Equal(group.key, encodedKey) {
			return nil, errors.New("listener key encoding changed")
		}
	}
	if group == nil {
		if action == removeListener {
			return nil, nil
		}
		var err error
		group, err = bc.newListenerGroup(key, encodedKey, filter)
		if err != nil {
			return nil, err
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	_, active := group.listeners[listenerOwner{group, listener, filter}]
	if action == removeListener {
		if !active {
			return nil, nil
		}
		return group, nil
	}

	if len(group.listeners) == 0 {
		if key != nil {
			group.representative = *key
			r.keys[*key] = group
			if bc.format == "json" {
				r.byJSON[string(group.key[1:])] = group
			}
		} else {
			r.filters[filter] = group
			if wire := r.set.routes[group.selector()]; wire != nil {
				group.filterID = wire.filterID
			}
			r.byID[group.filterID] = append(r.byID[group.filterID], group)
		}
	}
	if !active || priming {
		group.pending = &pendingListener[K, V]{listener: listener, priming: priming, cancel: stop}
	}
	return group, nil
}

// finishListener commits the acknowledged change, or discards just the
// pending member. A failed upgrade or removal preserves existing members.
func (bc *baseClient[K, V]) finishListener(ctx context.Context, group *listenerGroup[K, V], listener MapListener[K, V], key *K, filter filters.Filter, subscribe bool, flags listenerFlags, err error) (bool, error) {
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
			id := group.selector()
			wire := r.set.routes[id]
			if wire == nil {
				wire = &subscription{key: group.key, filter: group.filter, filterID: group.filterID,
					installed: flags, owners: make(map[listenerOwner]listenerFlags)}
				r.set.routes[id] = wire
			}
			owner := listenerOwner{group, listener, filter}
			group.listeners[owner] = flags
			wire.owners[owner] = flags
			if pending != nil && len(pending.events) > 0 {
				early = &listenerDelivery[K, V]{listeners: []MapListener[K, V]{listener}, events: pending.events}
				if !bc.isNearCacheListener(listener) {
					r.enqueue(*early)
					early = nil
				}
			}
		} else {
			owner := listenerOwner{group, listener, filter}
			delete(group.listeners, owner)
			r.set.drop(group.selector(), owner)
		}
	}
	empty := len(group.listeners) == 0
	if empty {
		if key != nil {
			delete(r.keys, group.representative)
			if bc.format == "json" {
				delete(r.byJSON, string(group.key[1:]))
			}
		} else {
			delete(r.filters, filter)
			siblings := slices.DeleteFunc(r.byID[group.filterID], func(g *listenerGroup[K, V]) bool { return g == group })
			if len(siblings) == 0 {
				delete(r.byID, group.filterID)
			} else {
				r.byID[group.filterID] = siblings
			}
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
	group := &listenerGroup[K, V]{listeners: make(map[listenerOwner]listenerFlags)}
	var err error
	if key != nil {
		group.key = encodedKey
	} else {
		switch filter.(type) {
		case filters.MapEventFilter, *filters.MapEventFilter, *projectionFilter:
		default:
			if !filters.IsEventSelector(filter) {
				filter = filters.NewEventFilterFromFilter(filter)
			}
		}
		group.filterID = nextFilterID()
		group.filter, err = bc.session.encodeControl(filter)
	}
	return group, err
}

// gRPC v1 can send SetSynchronous to the proxy. User callbacks must still be able to
// issue requests on the stream that delivered the event. Only the internal
// near-cache listener performs local maintenance inline on the receive loop.
func (bc *baseClient[K, V]) isNearCacheListener(listener MapListener[K, V]) bool {
	_, reader := listener.(*readerListener[K, V])
	return reader || bc.nearCacheListener != nil && listener == bc.nearCacheListener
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
			listener.dispatch(d.events[i].detached())
		}
	}
}

func (set *listenerSet) drop(id selector, owner listenerOwner) {
	if w := set.routes[id]; w != nil {
		delete(w.owners, owner)
		if len(w.owners) == 0 {
			delete(set.routes, id)
		}
	}
}

// A release must not remove a shared route until its last owner leaves.
// Destroy already removes the remote subscriptions. Legacy streams are
// private to their handles, so canceling the stream is sufficient.
func (bc *baseClient[K, V]) detachListeners(release bool) {
	r := bc.listeners
	if bc.getProtocolVersion() == 0 {
		r.set.recovery.stop()
	}
	r.set.changes <- struct{}{}
	defer func() { <-r.set.changes }()
	notify := release && bc.listenerActive() && bc.getProtocolVersion() > 0
	bc.released.Store(true)
	bc.listenerGap()
	ctx, cancel := context.WithTimeout(context.Background(), bc.session.GetRequestTimeout())
	defer cancel()
	detach := func(g *listenerGroup[K, V]) {
		id := g.selector()
		wire := r.set.routes[id]
		for owner := range g.listeners {
			r.set.drop(id, owner)
		}
		if !notify || wire == nil || len(wire.owners) > 0 || !r.set.recovery.available() {
			return
		}
		if err := wire.change(ctx, bc.session.v1StreamManagerCache, bc.name, false); err != nil {
			// The server may still have the subscription. Recover only
			// surviving handles before allowing same-name reuse.
			logMessage(WARNING, "unable to detach listener on %s: %v", bc.name, err)
			r.set.recovery.disconnect()
		}
	}
	for _, g := range r.keys {
		detach(g)
	}
	for _, g := range r.filters {
		detach(g)
	}
}

// Never block a receiver on user code, including when the head callback
// issues a request on this stream. Overflow invalidates the generation.
const maxQueuedDeliveries = 1024

func (r *listenerRegistry[K, V]) enqueue(delivery listenerDelivery[K, V]) {
	if len(r.deliveries) >= maxQueuedDeliveries {
		r.paused = true
		r.deliveries = nil
		logMessage(WARNING, "listener delivery overflow on %s, restarting stream", r.set.name)
		r.set.recovery.disconnect()
		return
	}
	r.deliveries = append(r.deliveries, delivery)
	r.startLocked()
}

func (r *listenerRegistry[K, V]) startLocked() {
	if !r.running && !r.paused && len(r.deliveries) > 0 {
		r.running = true
		go r.drain()
	}
}

func (r *listenerRegistry[K, V]) drain() {
	for {
		r.mu.Lock()
		if r.paused || len(r.deliveries) == 0 || !r.set.recovery.available() {
			r.running = false
			r.mu.Unlock()
			return
		}
		next := r.deliveries[0]
		r.deliveries[0] = listenerDelivery[K, V]{}
		r.deliveries = r.deliveries[1:]
		r.mu.Unlock()
		next.dispatch()
	}
}

func (bc *baseClient[K, V]) listenerGap() {
	bc.invalidatePages()
	r := bc.listeners
	r.mu.Lock()
	defer r.mu.Unlock()
	r.paused = true
	r.deliveries = nil
	bc.readers.reset(!bc.listenerActive() || bc.session.IsClosed())
	if bc.nearCache != nil {
		bc.nearCache.Clear()
	}
}

func (bc *baseClient[K, V]) listenerReady() {
	r := bc.listeners
	r.mu.Lock()
	defer r.mu.Unlock()
	if bc.released.Load() || bc.destroyed.Load() {
		return
	}
	r.paused = false
	r.startLocked()
}

func (bc *baseClient[K, V]) dispatchMapEvent(event *mapEvent[K, V], ids []int64) {
	key, err := event.Key()
	if err != nil {
		logMessage(WARNING, "unable to deserialize map event key: %v", err)
	}
	r := bc.listeners
	if !bc.listenerActive() || bc.session.IsClosed() {
		return
	}
	r.mu.Lock()
	var async []MapListener[K, V]
	var local []MapListener[K, V]
	// Union the matching groups for this notification only. Two separate
	// notifications may carry the same key and values.
	seen := make(map[MapListener[K, V]]struct{})
	var pending *pendingListener[K, V]
	collect := func(group *listenerGroup[K, V]) {
		if group == nil {
			return
		}
		// The change token permits only one in-flight registration.
		if group.pending != nil && (!event.isPriming || group.pending.priming) {
			pending = group.pending
		}
		if event.isPriming {
			// Only the pending subscriber requested this refresh. Recovery
			// primes all active owners, including those on a sibling handle.
			if w := r.set.refreshing.Load(); w != nil && bytes.Equal(w.key, group.key) {
				return
			}
		}
		for owner, flags := range group.listeners {
			if event.isPriming && !flags.priming {
				continue
			}
			listener := owner.listener.(MapListener[K, V])
			if _, ok := seen[listener]; ok {
				continue
			}
			seen[listener] = struct{}{}
			if bc.isNearCacheListener(listener) {
				local = append(local, listener)
			} else {
				async = append(async, listener)
			}
		}
	}
	// A JSON object decoded into an interface key is not hashable.
	// Still deliver filter events so the near cache can invalidate.
	// A projected event belongs only to its transformer filter IDs. A key
	// listener receives a separate event containing the original values.
	if !event.transformed {
		if key != nil && reflect.ValueOf(*key).Comparable() {
			if bc.format == "json" && event.keyBytes != nil {
				// Key already checked the original frame for lossless decoding.
				token, normalizeErr := jsonkey.Normalize(bytes.TrimSpace((*event.keyBytes)[1:]))
				if normalizeErr == nil {
					collect(r.byJSON[string(token)])
				}
			} else {
				collect(r.keys[*key])
			}
		} else if len(r.keys) > 0 {
			// An unreadable key cannot identify its per-key maintenance
			// listener. Withdraw possible hits and revoke all pending fills.
			if cache := bc.nearCache; cache != nil && cache.present != nil {
				cache.Clear()
			}
			bc.readers.reset(false)
		}
	}
	for _, id := range ids {
		for _, g := range r.byID[id] {
			collect(g)
		}
	}
	// Wait until all active groups have matched before staging early
	// events. A listener already receiving this event needs no second copy.
	if pending != nil {
		if _, active := seen[pending.listener]; !active {
			if len(pending.events) == maxPendingEvents {
				pending.cancel(errListenerOverflow)
			} else {
				pending.events = append(pending.events, *event)
			}
		}
	}
	if len(async) != 0 {
		r.enqueue(listenerDelivery[K, V]{listeners: async, events: []mapEvent[K, V]{*event}})
	}
	// The last ACK opens the near-cache gate before every handle's
	// callback worker has resumed. Process changes as soon as reads can
	// start, including in that interval.
	if len(local) > 0 && r.set.recovery.available() {
		for _, l := range local {
			l.dispatch(event)
		}
	}
	r.mu.Unlock()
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
	sendErr <-chan error
	cleanup func()
}

func (op *pendingAck) wait(ctx context.Context) error {
	defer op.cleanup()
	select {
	case err := <-op.ack:
		return err
	case err := <-op.sendErr:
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

func (bc *baseClient[K, V]) sendListener(ctx context.Context, group *listenerGroup[K, V], flags listenerFlags, subscribe bool) (*pendingAck, error) {
	if bc.getProtocolVersion() == 0 {
		return bc.eventManager.sendListener(group, subscribe, flags.lite, false)
	}
	return bc.session.v1StreamManagerCache.sendListener(ctx, bc.name, subscribe, ensureKeyOrFilterGrpcV1(group.key, group.filter), flags.lite, flags.synchronous, false, group.filterID)
}

// The constructor holds session.mapMutex until this cleanup finishes.
func (bc *baseClient[K, V]) rollbackListenerSetup() {
	if bc.eventManager != nil {
		bc.eventManager.close()
	} else if bc.session.getNamedMapClient(bc.name) == nil && bc.session.getNamedCacheClient(bc.name) == nil {
		bc.session.cacheIDMap.Remove(bc.name)
	}
}

// Prepare the compensating change synchronously, but do not make a canceled
// listener wait for a blocked v1 writer. The change token covers both ACKs.
func (bc *baseClient[K, V]) listenerUndo(group *listenerGroup[K, V], flags listenerFlags, subscribe bool) (func(context.Context) error, error) {
	if bc.getProtocolVersion() == 0 {
		op, err := bc.eventManager.sendListener(group, subscribe, flags.lite, false)
		if err != nil {
			return nil, err
		}
		return op.wait, nil
	}
	m := bc.session.v1StreamManagerCache
	req, err := m.newMapListenerRequest(bc.name, subscribe, ensureKeyOrFilterGrpcV1(group.key, group.filter), group.filterID, flags.lite, flags.synchronous, false, nil)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) error {
		op, err := m.sendForAck(ctx, req, pb.NamedCacheRequestType_MapListener)
		if err != nil {
			return err
		}
		return op.wait(ctx)
	}, nil
}
