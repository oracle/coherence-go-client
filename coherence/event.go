/*
 * Copyright (c) 2022, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	"github.com/oracle/coherence-go-client/v2/proto"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// EntryInserted this event indicates that an entry has been added to the cache.
	EntryInserted MapEventType = "insert"

	// EntryUpdated this event indicates that an entry has been updated in the cache.
	EntryUpdated MapEventType = "update"

	// EntryDeleted this event indicates that an entry has been removed from the cache.
	EntryDeleted MapEventType = "delete"

	// Destroyed raised when a storage for a given cache is destroyed
	// usually as a result of a call to NamedMap.Destroy().
	Destroyed MapLifecycleEventType = "map_destroyed"

	// Truncated raised when a storage for a given cache is truncated
	// as a result of a call to NamedMap.Truncate().
	Truncated MapLifecycleEventType = "map_truncated"

	// Released raised when the local resources for a cache has been released
	// as a result of a call to NamedMap.Release().
	Released MapLifecycleEventType = "map_released"

	// Connected is reserved for the initial connection. NewSession returns
	// after opening the session and does not replay this event to listeners.
	Connected SessionLifecycleEventType = "session_connected"

	// Disconnected signals loss of the gRPC channel or the foreground
	// Extend cache connection. Independent subscription gaps are separate.
	Disconnected SessionLifecycleEventType = "session_disconnected"

	// Reconnected signals gRPC recovery after the cache listener barrier,
	// or a new Extend foreground handshake. Views rebuild independently.
	Reconnected SessionLifecycleEventType = "session_reconnected"

	// Closed raised when the session has been closed.
	Closed SessionLifecycleEventType = "session_closed"
)

// MapEventType describes an event raised by a cache mutation.
type MapEventType string

// MapLifecycleEventType describes an event type that may be raised during the lifecycle
// of a cache.
type MapLifecycleEventType string

// SessionLifecycleEventType describes an event that may be raised during the lifecycle
// of a Session.
type SessionLifecycleEventType string

var (
	// counter used to generate unique request identifiers.
	counter int32
	// filterCounter used to generate unique filter identifiers.
	filterCounter int64

	// defaultFilter the filter used when no key or filter is specified during
	// listener registration.
	defaultFilter filters.Filter = *filters.NewEventFilterFromFilter(filters.Always())

	_ SessionLifecycleListener             = &sessionLifecycleListener{}
	_ MapLifecycleListener[string, string] = &mapLifecycleListener[string, string]{}

	ErrNotSupported = errors.New("this attribute is not support for gRPC v0 clients")
)

type eventStream struct {
	listenerStream
	grpcStream proto.NamedCacheService_EventsClient
	cancel     func()
}

// eventEmitter is used to register and emit events to said handlers.
// The type parameter 'L', defines the event label.
// Tye type parameter 'E', defines the event type.
type eventEmitter[L comparable, E any] struct {
	mutex     sync.RWMutex
	callbacks map[L][]func(E)
}

// newEventEmitter creates/initializes and returns a pointer to an eventEmitter.
func newEventEmitter[L comparable, E any]() *eventEmitter[L, E] {
	return &eventEmitter[L, E]{
		callbacks: map[L][]func(E){},
	}
}

// on registers a callback to be notified when an event associated with
// the specified label is raised.
func (ee *eventEmitter[L, E]) on(label L, callback func(E)) {
	ee.mutex.Lock()
	defer ee.mutex.Unlock()

	cbs, present := ee.callbacks[label]
	if !present {
		cbs = []func(E){}
	}
	result := append(cbs, callback)
	ee.callbacks[label] = result
}

func (ee *eventEmitter[L, E]) snapshot(label L) []func(E) {
	ee.mutex.RLock()
	callbacks := slices.Clone(ee.callbacks[label])
	ee.mutex.RUnlock()
	return callbacks
}

func (ee *eventEmitter[L, E]) emit(label L, event E) {
	for _, f := range ee.snapshot(label) {
		f(event)
	}
}

// SessionLifecycleEvent defines a session lifecycle event
type SessionLifecycleEvent interface {
	Type() SessionLifecycleEventType
	Source() *Session
}

type sessionLifecycleEvent struct {
	source    *Session
	eventType SessionLifecycleEventType
}

func newSessionLifecycleEvent(session *Session, eventType SessionLifecycleEventType) SessionLifecycleEvent {
	return &sessionLifecycleEvent{
		eventType: eventType,
		source:    session,
	}
}

func (se *sessionLifecycleEvent) Type() SessionLifecycleEventType {
	return se.eventType
}

func (se *sessionLifecycleEvent) Source() *Session {
	return se.source
}

func (se *sessionLifecycleEvent) String() string {
	return fmt.Sprintf("SessionLifecycleEvent{source=%v, format=%s}", se.Source(), se.Type())
}

// MapLifecycleEvent describes an event that may be raised during the lifecycle
// of a cache.
type MapLifecycleEvent[K comparable, V any] interface {
	// Source returns the source of this MapLifecycleEvent.
	Source() NamedMap[K, V]

	// Type returns the MapLifecycleEventType for this MapLifecycleEvent.
	Type() MapLifecycleEventType
}

func newMapLifecycleEvent[K comparable, V any](nm NamedMap[K, V], eventType MapLifecycleEventType) MapLifecycleEvent[K, V] {
	return &mapLifecycleEvent[K, V]{source: nm, eventType: eventType}
}

type mapLifecycleEvent[K comparable, V any] struct {
	// source the source of the event
	source NamedMap[K, V]

	// Type this event's MapLifecycleEventType
	eventType MapLifecycleEventType
}

// Type returns the MapLifecycleEventType for this MapLifecycleEvent.
func (l *mapLifecycleEvent[K, V]) Type() MapLifecycleEventType {
	return l.eventType
}

// Source returns the source of this MapLifecycleEvent.
func (l *mapLifecycleEvent[K, V]) Source() NamedMap[K, V] {
	return l.source
}

// String returns a string representation of a [MapLifecycleEvent].
func (l *mapLifecycleEvent[K, V]) String() string {
	return fmt.Sprintf("MapLifecycleEvent{source=%v, type=%s}", l.Source().GetCacheName(), l.Type())
}

// MapEvent an event which indicates that the content of the [NamedMap] or
// [NamedCache] has changed (i.e., an entry has been added, updated, and/or
// removed).
type MapEvent[K comparable, V any] interface {
	// Source returns the source of this MapEvent.
	Source() NamedMap[K, V]

	// Key returns the key of the entry for which this event was raised.
	Key() (*K, error)

	// OldValue returns the old value, if any, of the entry for which this event
	// was raised.
	OldValue() (*V, error)

	// NewValue returns the new value, if any, of the entry for which this event
	// was raised.
	NewValue() (*V, error)

	// Type returns the MapEventType for this MapEvent.
	Type() MapEventType

	// IsExpired reports expiry on gRPC v1 or Extend v9+. The v0 protocol omits this flag and returns ErrNotSupported.
	IsExpired() (bool, error)

	// IsPriming reports the server priming flag on either protocol.
	IsPriming() (bool, error)

	// IsSynthetic reports the server synthetic flag, independent of expiry.
	IsSynthetic() (bool, error)
}

// mapEvent struct containing data members to satisfy the [MapEvent] contract.
type mapEvent[K comparable, V any] struct {
	trace extend.Trace

	// source the source of the event
	source NamedMap[K, V]

	// Type this event's MapEventType
	eventType MapEventType

	// keyBytes the bytes for the event key
	keyBytes *[]byte

	// key the deserialized key.
	key *K

	// oldValueBytes the bytes for the old value, if any, associated with this key
	oldValueBytes *[]byte

	// oldValue the deserialized old value, if any, associated with this key
	oldValue *V

	// newValueBytes the bytes for the new value, if any, associated with this key
	newValueBytes *[]byte

	// newValue the deserialized new value, if any, associated with this key
	newValue *V

	// hasExpiry distinguishes omitted metadata from a reported false.
	hasExpiry bool

	// isExpired indicates if the event is an expiry event, on gRPC v1 or Extend v9+
	isExpired bool

	transformed bool
	isPriming   bool
	isSynthetic bool
}

// newMapEvent creates and returns a pointer to a new [MapEvent].
func newMapEvent[K comparable, V any](source NamedMap[K, V], response *proto.MapEventResponse) *mapEvent[K, V] {
	return &mapEvent[K, V]{
		source:        source,
		transformed:   response.TransformationState == proto.MapEventResponse_TRANSFORMED,
		eventType:     listenerEventType(response.Id, response.Priming, response.Synthetic),
		isPriming:     response.Priming,
		isSynthetic:   response.Synthetic,
		keyBytes:      &response.Key,
		oldValueBytes: &response.OldValue,
		newValueBytes: &response.NewValue,
	}
}

// The receiver may already have decoded the key for routing. Share only
// immutable wire bytes, decoding mutable fields lazily on the callback worker.
func (e mapEvent[K, V]) detached() *mapEvent[K, V] {
	if e.keyBytes != nil {
		e.key = nil
	}
	e.oldValue, e.newValue = nil, nil
	return &e
}

// Key returns the key of the entry for which this event was raised.
func (e *mapEvent[K, V]) Key() (*K, error) {
	if e.key == nil {
		var source = e.source
		var serializer = source.getBaseClient().keySerializer
		keyDeser, err := serializer.Deserialize(*e.keyBytes)
		if err != nil {
			return nil, err
		}
		e.key = keyDeser
	}
	return e.key, nil
}

// OldValue returns the old value, if any, of the entry for which this event
// was raised.
func (e *mapEvent[K, V]) OldValue() (*V, error) {
	if e.oldValueBytes == nil {
		return nil, nil
	}
	if e.oldValue == nil {
		var source = e.source
		var serializer = source.getBaseClient().valueSerializer
		valDeser, err := serializer.Deserialize(*e.oldValueBytes)
		if err != nil {
			return nil, err
		}
		e.oldValue = valDeser
	}
	return e.oldValue, nil
}

// IsExpired reports expiry on gRPC v1 or Extend v9+. The v0 protocol omits this flag and returns ErrNotSupported.
func (e *mapEvent[K, V]) IsExpired() (bool, error) {
	if e.hasExpiry {
		return e.isExpired, nil
	}
	return false, ErrNotSupported
}

// IsPriming reports the server priming flag on either protocol.
func (e *mapEvent[K, V]) IsPriming() (bool, error) {
	return e.isPriming, nil
}

// IsSynthetic reports the server synthetic flag, independent of expiry.
func (e *mapEvent[K, V]) IsSynthetic() (bool, error) {
	return e.isSynthetic, nil
}

// NewValue returns the new value, if any, of the entry for which this event
// was raised.
func (e *mapEvent[K, V]) NewValue() (*V, error) {
	if e.newValueBytes == nil {
		return nil, nil
	}
	if e.newValue == nil {
		source := e.source
		serializer := source.getBaseClient().valueSerializer
		valDeser, err := serializer.Deserialize(*e.newValueBytes)
		if err != nil {
			return nil, err
		}
		e.newValue = valDeser
	}
	return e.newValue, nil
}

// Type returns the MapEventType for this [MapEvent].
func (e *mapEvent[K, V]) Type() MapEventType {
	return e.eventType
}

// Source returns the source of this [MapEvent].
func (e *mapEvent[K, V]) Source() NamedMap[K, V] {
	return e.source
}

// String returns the string representation of this [MapEvent].
func (e *mapEvent[K, V]) String() string {
	source := e.source
	key, keyErr := e.Key()
	oldValue, oldErr := e.OldValue()
	newValue, newErr := e.NewValue()

	keyEval := func(val *K, err error) any {
		if err != nil {
			return "error"
		}
		return *val
	}

	valueEval := func(val *V, err error) any {
		if err != nil {
			return "error"
		}
		if val == nil {
			return "nil"
		}
		return *val
	}
	return fmt.Sprintf("MapEvent{source=%v, name=%s, type=%s, key=%v, oldValue=%v, newValue=%v}",
		source.GetCacheName(), source.Name(), e.eventType, keyEval(key, keyErr), valueEval(oldValue, oldErr), valueEval(newValue, newErr))
}

type SessionLifecycleListener interface {
	OnAny(callback func(SessionLifecycleEvent)) SessionLifecycleListener
	OnConnected(callback func(SessionLifecycleEvent)) SessionLifecycleListener
	OnClosed(callback func(SessionLifecycleEvent)) SessionLifecycleListener
	OnDisconnected(callback func(SessionLifecycleEvent)) SessionLifecycleListener
	OnReconnected(callback func(SessionLifecycleEvent)) SessionLifecycleListener
	getEmitter() *eventEmitter[SessionLifecycleEventType, SessionLifecycleEvent]
}

type sessionLifecycleListener struct {
	emitter *eventEmitter[SessionLifecycleEventType, SessionLifecycleEvent]
}

func (sl *sessionLifecycleListener) getEmitter() *eventEmitter[SessionLifecycleEventType, SessionLifecycleEvent] { //lint:ignore U1000
	return sl.emitter
}

// NewSessionLifecycleListener creates and returns a pointer to a new [SessionLifecycleListener] instance.
func NewSessionLifecycleListener() SessionLifecycleListener {
	return &sessionLifecycleListener{newEventEmitter[SessionLifecycleEventType, SessionLifecycleEvent]()}
}

// on registers a callback for the specified [MapEventType].
func (sl *sessionLifecycleListener) on(event SessionLifecycleEventType, callback func(SessionLifecycleEvent)) SessionLifecycleListener {
	sl.emitter.on(event, callback)
	return sl
}

// OnConnected registers a callback that will be notified when a [Session] is connected.
func (sl *sessionLifecycleListener) OnConnected(callback func(SessionLifecycleEvent)) SessionLifecycleListener {
	return sl.on(Connected, callback)
}

// OnDisconnected registers a callback that will be notified when a [Session] is disconnected.
func (sl *sessionLifecycleListener) OnDisconnected(callback func(SessionLifecycleEvent)) SessionLifecycleListener {
	return sl.on(Disconnected, callback)
}

// OnReconnected registers a callback that will be notified when a [Session] is reconnected.
func (sl *sessionLifecycleListener) OnReconnected(callback func(SessionLifecycleEvent)) SessionLifecycleListener {
	return sl.on(Reconnected, callback)
}

// OnClosed registers a callback that will be notified when a [Session] is closed.
func (sl *sessionLifecycleListener) OnClosed(callback func(SessionLifecycleEvent)) SessionLifecycleListener {
	return sl.on(Closed, callback)
}

// OnAny registers a callback that will be notified when a [Session] is connected, disconnected, reconnected or closed.
func (sl *sessionLifecycleListener) OnAny(callback func(SessionLifecycleEvent)) SessionLifecycleListener {
	return sl.on(Closed, callback).OnConnected(callback).OnDisconnected(callback).OnReconnected(callback)
}

// MapLifecycleListener allows registering callbacks to be notified when lifecycle events
// (truncated or released) occur against a [NamedMap] or [NamedCache].
type MapLifecycleListener[K comparable, V any] interface {
	OnAny(callback func(MapLifecycleEvent[K, V])) MapLifecycleListener[K, V]
	OnDestroyed(callback func(MapLifecycleEvent[K, V])) MapLifecycleListener[K, V]
	OnTruncated(callback func(MapLifecycleEvent[K, V])) MapLifecycleListener[K, V]
	OnReleased(callback func(MapLifecycleEvent[K, V])) MapLifecycleListener[K, V]
	getEmitter() *eventEmitter[MapLifecycleEventType, MapLifecycleEvent[K, V]]
}

type mapLifecycleListener[K comparable, V any] struct { //lint:ignore U1000 - required due to linter issues with generics
	emitter *eventEmitter[MapLifecycleEventType, MapLifecycleEvent[K, V]]
}

func (l *mapLifecycleListener[K, V]) getEmitter() *eventEmitter[MapLifecycleEventType, MapLifecycleEvent[K, V]] {
	return l.emitter
}

// NewMapLifecycleListener creates and returns a pointer to a new [MapLifecycleListener] instance.
func NewMapLifecycleListener[K comparable, V any]() MapLifecycleListener[K, V] {
	return &mapLifecycleListener[K, V]{newEventEmitter[MapLifecycleEventType, MapLifecycleEvent[K, V]]()}
}

// on registers a callback for the specified MapEventType
func (l *mapLifecycleListener[K, V]) on(event MapLifecycleEventType, callback func(MapLifecycleEvent[K, V])) MapLifecycleListener[K, V] {
	l.emitter.on(event, callback)
	return l
}

// OnDestroyed registers a callback that will be notified when a [NamedMap] is destroyed.
func (l *mapLifecycleListener[K, V]) OnDestroyed(callback func(MapLifecycleEvent[K, V])) MapLifecycleListener[K, V] {
	return l.on(Destroyed, callback)
}

// OnTruncated registers a callback that will be notified when a [NamedMap] is truncated.
func (l *mapLifecycleListener[K, V]) OnTruncated(callback func(MapLifecycleEvent[K, V])) MapLifecycleListener[K, V] {
	return l.on(Truncated, callback)
}

// OnReleased registers a callback that will be notified when a [NamedMap] is released.
func (l *mapLifecycleListener[K, V]) OnReleased(callback func(MapLifecycleEvent[K, V])) MapLifecycleListener[K, V] {
	return l.on(Released, callback)
}

// OnAny registers a callback that will be notified when any [NamedMap] event occurs.
func (l *mapLifecycleListener[K, V]) OnAny(callback func(MapLifecycleEvent[K, V])) MapLifecycleListener[K, V] {
	return l.OnTruncated(callback).OnDestroyed(callback).OnReleased(callback)
}

// MapListener allows registering callbacks to be notified when mutations events
// occur within a [NamedMap] or [NamedCache].
type MapListener[K comparable, V any] interface {
	// OnInserted registers a callback that will be notified when an entry is inserted.
	OnInserted(callback func(MapEvent[K, V])) MapListener[K, V]

	// OnUpdated registers a callback that will be notified when an entry is updated.
	OnUpdated(callback func(MapEvent[K, V])) MapListener[K, V]

	// OnDeleted registers a callback that will be notified when an entry is deleted.
	OnDeleted(callback func(MapEvent[K, V])) MapListener[K, V]

	// OnAny registers a callback that will be notified when any entry mutation has occurred.
	OnAny(callback func(MapEvent[K, V])) MapListener[K, V]
	dispatch(event MapEvent[K, V])

	// SetSynchronous sets this [MapListener] as synchronous.
	SetSynchronous()

	// SetPriming requests the current mapping on each add and on recovery.
	// Set it before registration. Use a key or InKeySet with Always.
	// Key sets register one key at a time. See docs/listener-priming.md.
	SetPriming()

	// IsSynchronous indicates this [MapListener] is synchronous.
	IsSynchronous() bool

	// IsPriming indicates this [MapListener] is priming.
	IsPriming() bool
}

// mapListener struct containing data members to satisfy the [MapListener] contract.
type mapListener[K comparable, V any] struct {
	emitter     *eventEmitter[MapEventType, MapEvent[K, V]]
	synchronous bool
	priming     bool
}

// NewMapListener creates and returns a pointer to a new [MapListener] instance.
func NewMapListener[K comparable, V any]() MapListener[K, V] {
	return &mapListener[K, V]{emitter: newEventEmitter[MapEventType, MapEvent[K, V]]()}
}

// dispatch dispatches the specified event to the appropriate group of listeners.
func (l *mapListener[K, V]) dispatch(event MapEvent[K, V]) { //nolint
	callbacks := l.emitter.snapshot(event.Type())
	for _, callback := range callbacks {
		// Multiple OnAny and type-specific callbacks can share a listener.
		// Keep the single internal maintenance callback on its inline path.
		if e, ok := event.(*mapEvent[K, V]); ok && len(callbacks) > 1 {
			callback(e.detached())
		} else {
			callback(event)
		}
	}
}

// on registers a callback for the specified [MapEventType].
func (l *mapListener[K, V]) on(event MapEventType, callback func(MapEvent[K, V])) MapListener[K, V] {
	l.emitter.on(event, callback)
	return l
}

// SetSynchronous sets this listener to be synchronous.
func (l *mapListener[K, V]) SetSynchronous() {
	l.synchronous = true
}

// SetPriming sets this listener to be a priming listener.
func (l *mapListener[K, V]) SetPriming() {
	l.priming = true
}

// IsSynchronous indicates if this listener is synchronous.
func (l *mapListener[K, V]) IsSynchronous() bool {
	return l.synchronous
}

// IsPriming indicates if this listener is a priming listener.
func (l *mapListener[K, V]) IsPriming() bool {
	return l.priming
}

// OnInserted registers a callback that will be notified when an entry is inserted.
func (l *mapListener[K, V]) OnInserted(callback func(MapEvent[K, V])) MapListener[K, V] {
	return l.on(EntryInserted, callback)
}

// OnUpdated registers a callback that will be notified when an entry is updated.
func (l *mapListener[K, V]) OnUpdated(callback func(MapEvent[K, V])) MapListener[K, V] {
	return l.on(EntryUpdated, callback)
}

// OnDeleted registers a callback that will be notified when an entry is deleted.
func (l *mapListener[K, V]) OnDeleted(callback func(MapEvent[K, V])) MapListener[K, V] {
	return l.on(EntryDeleted, callback)
}

// OnAny registers a callback that will be notified when any entry mutation has occurred.
func (l *mapListener[K, V]) OnAny(callback func(MapEvent[K, V])) MapListener[K, V] {
	return l.OnInserted(callback).OnUpdated(callback).OnDeleted(callback)
}

// mapEventManager handles a single v0 event stream. Listener changes on a
// handle are serialized, so at most one operation awaits an acknowledgement.
type mapEventManager[K comparable, V any] struct {
	view               *viewObserver
	bc                 *baseClient[K, V]
	namedMap           NamedMap[K, V]
	eventStream        *eventStream
	mutex              sync.RWMutex
	lifecycleListeners []*MapLifecycleListener[K, V]
	pending            *pendingListenerOp
}

type pendingListenerOp struct {
	uid       string
	subscribe bool
	ack       chan error
}

func newMapEventManager[K comparable, V any](namedMap *NamedMap[K, V], bc *baseClient[K, V]) (*mapEventManager[K, V], error) {
	return openMapEvents(context.Background(), *namedMap, bc, nil)
}

func openMapEvents[K comparable, V any](parent context.Context, namedMap NamedMap[K, V], bc *baseClient[K, V], view *viewObserver) (*mapEventManager[K, V], error) {
	return startMapEvents(parent, namedMap, bc, view, nil)
}

func startMapEvents[K comparable, V any](parent context.Context, namedMap NamedMap[K, V], bc *baseClient[K, V], view *viewObserver, restore context.Context) (*mapEventManager[K, V], error) {
	ctx, cancel := context.WithCancel(parent)
	stream, err := bc.client.Events(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	manager := &mapEventManager[K, V]{
		bc: bc, namedMap: namedMap, view: view,
		eventStream: &eventStream{grpcStream: stream, cancel: cancel, listenerStream: newListenerStream()},
	}
	req := manager.newSubscribeRequest("init")
	req.Type = proto.MapListenerRequest_INIT
	if err = stream.Send(&req); err != nil {
		cancel()
		return nil, err
	}
	if restore != nil {
		init := &pendingListenerOp{uid: req.Uid, subscribe: true, ack: make(chan error, 1)}
		manager.pending = init
		go manager.receive()
		select {
		case err = <-init.ack:
		case <-manager.eventStream.done:
			err = manager.eventStream.err
		case <-restore.Done():
			err = restore.Err()
		}
		if err != nil {
			cancel()
			<-manager.eventStream.done
			return nil, err
		}
	} else {
		go manager.receive()
	}
	return manager, nil
}

func (m *mapEventManager[K, V]) close() {
	m.eventStream.cancel()
}

// addLifecycleListener adds the specified [MapLifecycleListener].
func (m *mapEventManager[K, V]) addLifecycleListener(listener MapLifecycleListener[K, V]) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	for _, e := range m.lifecycleListeners {
		if *e == listener {
			return
		}
	}
	m.lifecycleListeners = append(m.lifecycleListeners, &listener)
}

// removeLifecycleListener removes the specified [MapLifecycleListener].
func (m *mapEventManager[K, V]) removeLifecycleListener(listener MapLifecycleListener[K, V]) {
	m.mutex.Lock()
	defer m.mutex.Unlock()

	idx := -1
	listeners := m.lifecycleListeners
	for i, c := range listeners {
		if *c == listener {
			idx = i
			break
		}
	}
	if idx != -1 {
		result := append(listeners[:idx], listeners[idx+1:]...)
		m.lifecycleListeners = result
	}
}

func (m *mapEventManager[K, V]) sendListener(group *listenerGroup[K, V], subscribe, lite, priming bool) (*pendingAck, error) {
	req := m.newSubscribeRequest("listener")
	req.Subscribe, req.Lite, req.Priming = subscribe, lite, priming
	if group.filterID != 0 {
		req.Type, req.Filter, req.FilterId = proto.MapListenerRequest_FILTER, group.filter, group.filterID
	} else {
		req.Type, req.Key = proto.MapListenerRequest_KEY, group.key
	}
	op := &pendingListenerOp{uid: req.Uid, subscribe: subscribe, ack: make(chan error, 1)}
	m.mutex.Lock()
	m.pending = op
	m.mutex.Unlock()
	cleanup := func() {
		m.mutex.Lock()
		m.pending = nil
		m.mutex.Unlock()
	}
	if err := m.eventStream.grpcStream.Send(&req); err != nil {
		cleanup()
		return nil, err
	}
	return &pendingAck{stream: &m.eventStream.listenerStream, ack: op.ack, cleanup: cleanup}, nil
}

func (m *mapEventManager[K, V]) acknowledge(uid string, subscribe bool, err error) {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	op := m.pending
	if op != nil && op.uid == uid && (err != nil || op.subscribe == subscribe) {
		m.pending = nil
		op.ack <- err
	}
}

func (m *mapEventManager[K, V]) receive() {
	stream := m.eventStream
	defer stream.cancel()
	defer close(stream.done)
	if m.view != nil {
		defer func() { m.view.lost(stream.err) }()
	}
	for {
		response, err := stream.grpcStream.Recv()
		if err != nil {
			stream.err = err
			return
		}
		switch response.ResponseType.(type) {
		case *proto.MapListenerResponse_Event:
			event := response.GetEvent()
			if m.view != nil && m.view.primeLegacy != nil {
				m.view.primeLegacy(event)
			} else if m.view != nil {
				m.view.deliver(event.FilterIds, event.Id, event.Key, event.NewValue, event.TransformationState == proto.MapEventResponse_TRANSFORMED)
			} else {
				m.bc.dispatchMapEvent(newMapEvent(m.namedMap, event), event.FilterIds)
			}
		case *proto.MapListenerResponse_Subscribed:
			m.acknowledge(response.GetSubscribed().GetUid(), true, nil)
		case *proto.MapListenerResponse_Unsubscribed:
			m.acknowledge(response.GetUnsubscribed().GetUid(), false, nil)
		case *proto.MapListenerResponse_Error:
			failure := response.GetError()
			m.acknowledge(failure.GetUid(), false, fmt.Errorf("listener request failed (%d): %s", failure.GetCode(), failure.GetMessage()))
		case *proto.MapListenerResponse_Truncated:
			if m.view != nil {
				m.view.lifecycle(Truncated)
				continue
			}
			m.dispatch(Truncated, func() MapLifecycleEvent[K, V] { return newMapLifecycleEvent(m.namedMap, Truncated) })
		case *proto.MapListenerResponse_Destroyed:
			if m.view != nil {
				m.view.lifecycle(Destroyed)
				continue
			}
			m.bc.destroyed.Store(true)
			m.bc.listeners.set.recovery.stop()
			m.dispatch(Destroyed, func() MapLifecycleEvent[K, V] { return newMapLifecycleEvent(m.namedMap, Destroyed) })
		}
	}
}

// newSubscribeRequest creates/initializes and returns a [proto.MapListenerRequest].
func (m *mapEventManager[K, V]) newSubscribeRequest(requestType string) proto.MapListenerRequest {
	return proto.MapListenerRequest{
		Subscribe: true,
		Trigger:   []byte{},
		Scope:     m.bc.sessionOpts.Scope,
		Priming:   false,
		Format:    m.bc.format,
		Cache:     m.bc.name,
		Uid:       generateRequestID(requestType, m.bc.name, m.bc.sessionOpts.Scope),
	}
}

func (m *mapEventManager[K, V]) dispatch(eventType MapLifecycleEventType, creator func() MapLifecycleEvent[K, V]) {
	m.bc.nearLifecycle(eventType)
	m.mutex.RLock()
	listeners := slices.Clone(m.lifecycleListeners)
	m.mutex.RUnlock()
	if len(listeners) > 0 {
		event := creator()
		for _, l := range listeners {
			(*l).getEmitter().emit(eventType, event)
		}
	}
}

// generateRequestID generates a unique request ID for a listener registration.
func generateRequestID(prefix string, cacheName string, scope string) string {
	nextID := atomic.AddInt32(&counter, 1)
	now := time.Now()
	return prefix + scope + "-" + cacheName + "-" + fmt.Sprint(now.UnixMilli()) + fmt.Sprint(nextID)
}

// nextFilterID returns a monotonically increasing filter identifier.
func nextFilterID() int64 {
	return atomic.AddInt64(&filterCounter, 1)
}

// eventTypeFromID returns the MapEventType from an int32 identifier.
func eventTypeFromID(id int32) MapEventType {
	switch id {
	case 1:
		return EntryInserted
	case 2:
		return EntryUpdated
	case 3:
		return EntryDeleted
	default:
		return "Zero"
	}
}

// A repeat can carry Java MapEventMessage's synthetic and priming bits
// in the update ID as well as in the two explicit metadata fields.
func listenerEventType(id int32, priming, synthetic bool) MapEventType {
	if priming && synthetic && id == 2|8|64 {
		return EntryUpdated
	}
	return eventTypeFromID(id)
}
