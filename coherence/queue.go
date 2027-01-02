/*
 * Copyright (c) 2024, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	// Queue defines a simple queue which stores data in a single partition and is limited to approx 2GB of storage.
	Queue NamedQueueType = NamedQueueType(pb1.NamedQueueType_Queue)

	// PagedQueue defines a queue which distributes data over the cluster and is only limited by the cluster capacity.
	PagedQueue NamedQueueType = NamedQueueType(pb1.NamedQueueType_PagedQueue)

	// Dequeue defines a simple double-ended queue that stores data in a single partition.
	Dequeue NamedQueueType = NamedQueueType(pb1.NamedQueueType_Deque)
)

var (
	_ NamedQueue[string] = &namedQueue[string]{}

	ErrQueueFailedOffer         = errors.New("did not return success for offer")
	ErrQueueDestroyedOrReleased = errors.New("this queue has been destroyed or released")
	ErrQueueNoSupported         = errors.New("the coherence server version must support protocol version 1 or above to use queues")
)

// NamedQueue defines a non-blocking Queue implementation.
type NamedQueue[V any] interface {
	// Clear clears all the entries from the queue.
	Clear(ctx context.Context) error

	// Destroy destroys this queue on the server and releases all resources. After this operation it is no longer usable.
	Destroy(ctx context.Context) error

	// IsEmpty returns true if this queue is empty.
	IsEmpty(ctx context.Context) (bool, error)

	// IsReady returns true if this queue is ready to receive requests.
	IsReady(ctx context.Context) (bool, error)

	// Size returns the current size of this queue.
	Size(ctx context.Context) (int32, error)

	// OfferTail inserts the specified value to the end of this queue if it is possible to do
	// so immediately without violating capacity restrictions. If queue is full then
	// [ErrQueueFailedOffer] is returned, if error is nil the element was added to the queue.
	OfferTail(ctx context.Context, value V) error

	// PeekHead retrieves, but does not remove, the head of this queue. If error is nil and nil value
	// return then there is no entry on the head of the queue.
	PeekHead(ctx context.Context) (*V, error)

	// PollHead retrieves and removes the head of this queue. If error is nil and the returned
	// value and error is nil this means that there was no entry on the head of the queue.
	PollHead(ctx context.Context) (*V, error)

	// GetName returns the cache name used for this queue.
	GetName() string

	// Release releases a queue and removes any resources associated with it on the client side.
	Release()

	// GetType returns the type of the [NamedQueue].
	GetType() NamedQueueType

	// AddLifecycleListener Adds a MapLifecycleListener that will receive events (truncated, destroyed) that occur
	// against the [NamedQueue].
	AddLifecycleListener(listener QueueLifecycleListener[V]) error

	// RemoveLifecycleListener removes the lifecycle listener that was previously registered to receive events.
	RemoveLifecycleListener(listener QueueLifecycleListener[V]) error
}

type baseQueueClient[V any] struct {
	queueType            NamedQueueType
	session              *Session
	valueSerializer      Serializer[V]
	name                 string
	manager              *streamManagerV1
	native               *extend.Queue
	retired, sawDestroy  bool // guarded by session.clientMutex
	queueID              int32
	destroying           bool // guarded by session.clientMutex
	mutex                *sync.RWMutex
	lifecycleListenersV1 []*QueueLifecycleListener[V]
}

// generateQueueLifecycleEvent emits the queue lifecycle events.
func (bq *baseQueueClient[V]) generateQueueLifecycleEvent(client interface{}, eventType QueueLifecycleEventType) {
	bq.mutex.RLock()
	listeners := slices.Clone(bq.lifecycleListenersV1)
	bq.mutex.RUnlock()
	namedQ, ok := client.(NamedQueue[V])
	if !ok || len(listeners) == 0 {
		return
	}
	event := newQueueLifecycleEvent(namedQ, eventType)
	// User callbacks may re-enter this service, including before Complete.
	notify := func() {
		for _, l := range listeners {
			(*l).getEmitter().emit(eventType, event)
		}
	}
	if eventType == QueueReleased {
		notify()
	} else {
		go notify()
	}
}

// On peer destruction the proxy can still resolve the name to the retired
// ID on this stream. Send new ensures to a fresh stream, but let every other
// handle and in-flight request finish on the generation that owns its ID.
func (m *streamManagerV1) drainQueues() {
	s := m.session
	if s.v1StreamManagerQueue == m {
		s.v1StreamManagerQueue = nil
		if s.drainingQueues == nil {
			s.drainingQueues = make(map[*streamManagerV1]bool)
		}
		s.drainingQueues[m] = true
	}
	m.closeDrainedQueues()
}

// Requires session.clientMutex. Session.Close also cancels streams with live siblings.
func (m *streamManagerV1) closeDrainedQueues() {
	s := m.session
	if s.drainingQueues[m] && len(m.queueNames) == 0 && m.queueCalls == 0 {
		delete(s.drainingQueues, m)
		m.eventStream.cancel()
	}
}

func (m *streamManagerV1) finishQueueCall() {
	s := m.session
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	m.queueCalls--
	m.closeDrainedQueues()
}

type queueHandle interface {
	QueueEventSubmitter
	queueManager() *streamManagerV1
	destroyPending() bool
	extendClosed() bool
}

func (bq *baseQueueClient[V]) queueManager() *streamManagerV1 { return bq.manager }
func (bq *baseQueueClient[V]) destroyPending() bool           { return bq.destroying }

func (bq *baseQueueClient[V]) extendClosed() bool {
	return bq.native != nil && bq.native.Closed()
}

func (m *streamManagerV1) queueEvent(resp *pb1.NamedQueueResponse) {
	s := m.session
	s.clientMutex.Lock()
	name, found := m.queueNames[resp.QueueId]
	if !found {
		// The last local handle may already have been released. The service
		// can still retain that name and send its deactivation later.
		if resp.Type == pb1.NamedQueueResponseType_Destroyed && s.v1StreamManagerQueue == m {
			m.drainQueues()
		}
		s.clientMutex.Unlock()
		return
	}
	client := s.queues[name]
	if resp.Type == pb1.NamedQueueResponseType_Destroyed {
		delete(m.queueNames, resp.QueueId)
		delete(s.queues, name)
		s.queueIDMap.Remove(name)
		if !client.destroyPending() {
			m.drainQueues()
		} else {
			m.closeDrainedQueues()
		}
	}
	s.clientMutex.Unlock()
	switch resp.Type {
	case pb1.NamedQueueResponseType_Destroyed:
		client.generateQueueLifecycleEvent(client, QueueDestroyed)
	case pb1.NamedQueueResponseType_Truncated:
		client.generateQueueLifecycleEvent(client, QueueTruncated)
	}
}

type namedQueue[V any] struct {
	*baseQueueClient[V]
}

// GetNamedQueue returns a new [NamedQueue].
func GetNamedQueue[V any](ctx context.Context, session *Session, queueName string, queueType NamedQueueType) (NamedQueue[V], error) {
	if queueType != Queue && queueType != PagedQueue {
		return nil, errors.New("use GetNamedDeQueue for a deque")
	}
	return getQueue[V](ctx, session, queueName, queueType)
}

// Existing siblings keep the stream that assigned their ID, even if a
// new generation has since issued the same numeric ID to another queue.
func (s *Session) currentQueue(name string) (queueHandle, error) {
	if s.GetTransport() == TransportExtend {
		s.clientMutex.Lock()
		defer s.clientMutex.Unlock()
		q := s.queues[name]
		if q != nil {
			if q.destroyPending() {
				return nil, ErrQueueDestroyedOrReleased
			}
			// A canceled exchange closes the socket before the reader's
			// retirement callback necessarily runs.
			if q.extendClosed() {
				delete(s.queues, name)
				return nil, nil
			}
		}
		return q, nil
	}
	s.clientMutex.RLock()
	q := s.queues[name]
	pending := q != nil && q.destroyPending()
	s.clientMutex.RUnlock()
	if q == nil {
		return nil, nil
	}
	owner := q.queueManager()
	select {
	case <-owner.eventStream.done:
		owner.retireMessaging()
		return nil, nil
	default:
	}
	if pending {
		return nil, ErrQueueDestroyedOrReleased
	}
	return q, nil
}

// Serialize acquisitions without holding the handle registry across an RPC.
func getQueue[V any](ctx context.Context, s *Session, name string, kind NamedQueueType) (NamedQueue[V], error) {
	if err := checkMessageType[V](s); err != nil {
		return nil, err
	}
	ctx, cancel := s.messagingContext(ctx)
	defer cancel()
	leave, err := s.queueGate.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	if s.IsClosed() {
		return nil, ErrClosed
	}
	existing, err := s.currentQueue(name)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		q, ok := existing.(NamedQueue[V])
		if !ok {
			return nil, getExistingError("NamedQueue", name)
		}
		if q.GetType() != kind {
			return nil, getDifferentQueueTypeError(name, kind)
		}
		return q, nil
	}
	if s.GetTransport() == TransportExtend {
		return openExtendQueue[V](ctx, s, name, kind)
	}
	m, err := s.openMessaging(ctx, queueServiceProtocol)
	if err != nil {
		return nil, err
	}
	req, err := m.newEnsureQueueRequest(name, kind)
	if err != nil {
		return nil, err
	}
	r, err := m.messagingCall(ctx, req, replyID, nil)
	if err != nil {
		return nil, err
	}
	bq := &baseQueueClient[V]{queueType: kind, name: name, queueID: r.id, session: s, manager: m, valueSerializer: messageSerializer[V](s), mutex: &sync.RWMutex{}}
	var q interface {
		NamedQueue[V]
		queueHandle
	} = &namedQueue[V]{bq}
	if kind == Dequeue {
		q = &namedDequeue[V]{bq}
	}
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	if s.IsClosed() {
		return nil, ErrClosed
	}
	if s.v1StreamManagerQueue != m {
		return nil, ErrMessagingDisconnected
	}
	if m.queueNames == nil {
		m.queueNames = make(map[int32]string)
	}
	if prior, ok := m.queueNames[r.id]; ok && prior != name {
		return nil, errors.New("queue ID already belongs to another handle")
	}
	m.queueNames[r.id] = name
	s.queueIDMap.Add(name, r.id)
	s.queues[name] = q
	return q, nil
}

// current requires session.clientMutex. Names and IDs can both be reused.
func (bq *baseQueueClient[V]) current() NamedQueue[V] {
	switch q := bq.session.queues[bq.name].(type) {
	case *namedQueue[V]:
		if q.baseQueueClient == bq {
			return q
		}
	case *namedDequeue[V]:
		if q.baseQueueClient == bq {
			return q
		}
	}
	return nil
}
func (bq *baseQueueClient[V]) active() bool {
	bq.session.clientMutex.RLock()
	defer bq.session.clientMutex.RUnlock()
	return bq.current() != nil && !bq.destroying && !bq.extendClosed()
}

// NamedQueue

func (nq *baseQueueClient[V]) Clear(ctx context.Context) error {
	if !nq.active() {
		return ErrQueueDestroyedOrReleased
	}

	if nq.native != nil {
		ctx, cancel := nq.session.messagingContext(ctx)
		defer cancel()
		return nq.native.Clear(ctx)
	}
	return nq.manager.genericQueueRequest(ctx, pb1.NamedQueueRequestType_Clear, nq.queueID)
}

func (nq *namedQueue[V]) Destroy(ctx context.Context) error {
	if !nq.active() {
		return ErrQueueDestroyedOrReleased
	}

	return releaseInternal[V](ctx, nq.baseQueueClient, true)
}

func releaseInternal[V any](ctx context.Context, bc *baseQueueClient[V], destroy bool) error {
	if bc.native != nil {
		return bc.closeExtend(ctx, destroy)
	}
	s := bc.session
	s.clientMutex.Lock()
	q := bc.current()
	if q == nil || bc.destroying {
		s.clientMutex.Unlock()
		return ErrQueueDestroyedOrReleased
	}
	event := QueueReleased
	if destroy {
		bc.destroying = true
		s.clientMutex.Unlock()
		err := bc.manager.genericQueueRequest(ctx, pb1.NamedQueueRequestType_Destroy, bc.queueID)
		s.clientMutex.Lock()
		bc.destroying = false
		if err != nil || bc.current() == nil {
			s.clientMutex.Unlock()
			return err
		}
		event = QueueDestroyed
	}
	delete(s.queues, bc.name)
	s.queueIDMap.Remove(bc.name)
	delete(bc.manager.queueNames, bc.queueID)
	bc.manager.closeDrainedQueues()
	s.clientMutex.Unlock()
	bc.generateQueueLifecycleEvent(q, event)
	return nil
}

func (nq *baseQueueClient[V]) IsEmpty(ctx context.Context) (bool, error) {
	if !nq.active() {
		return false, ErrQueueDestroyedOrReleased
	}

	if nq.native != nil {
		n, err := nq.Size(ctx)
		return n == 0 && err == nil, err
	}
	return nq.manager.genericBoolValueQueue(ctx, pb1.NamedQueueRequestType_IsEmpty, nq.queueID)
}

func (nq *baseQueueClient[V]) IsReady(ctx context.Context) (bool, error) {
	if !nq.active() {
		return false, ErrQueueDestroyedOrReleased
	}

	if nq.native != nil {
		return false, ErrUnsupportedOperation
	}
	return nq.manager.genericBoolValueQueue(ctx, pb1.NamedQueueRequestType_IsReady, nq.queueID)
}

func (nq *namedQueue[V]) GetName() string {
	return nq.name
}

func (nq *namedQueue[V]) GetType() NamedQueueType {
	return nq.queueType
}

func (nq *namedQueue[V]) Release() {
	_ = releaseInternal[V](context.Background(), nq.baseQueueClient, false)
}

func (nq *baseQueueClient[V]) Size(ctx context.Context) (int32, error) {
	if !nq.active() {
		return 0, ErrQueueDestroyedOrReleased
	}

	if nq.native != nil {
		ctx, cancel := nq.session.messagingContext(ctx)
		defer cancel()
		return nq.native.Size(ctx)
	}
	return nq.manager.sizeQueue(ctx, nq.queueID)
}

func (nq *namedQueue[V]) OfferTail(ctx context.Context, value V) error {
	_, err := Append(ctx, nq, value, 0)
	return err
}

// QueueExpiryNever disables expiration for one offer.
const QueueExpiryNever = -time.Millisecond

// ErrQueueExpiryUnsupported means the route lacks support or explicit qualification for expiring offers.
var ErrQueueExpiryUnsupported = errors.New("queue service does not support expiring offers")

// Append inserts at the tail and returns the server's signed insertion index.
// Zero TTL uses the queue default. Positive durations must be whole milliseconds.
// QueueExpiryNever explicitly disables expiry. No offer is retried.
func Append[V any](ctx context.Context, queue NamedQueue[V], value V, ttl time.Duration) (int64, error) {
	switch q := queue.(type) {
	case *namedQueue[V]:
		return q.offer(ctx, value, pb1.NamedQueueRequestType_OfferTail, ttl)
	case *namedDequeue[V]:
		return q.offer(ctx, value, pb1.NamedQueueRequestType_OfferTail, ttl)
	default:
		return 0, errors.New("append requires a Coherence queue")
	}
}

// Prepend is the head-insertion equivalent of Append for a deque.
func Prepend[V any](ctx context.Context, queue NamedDequeue[V], value V, ttl time.Duration) (int64, error) {
	q, ok := queue.(*namedDequeue[V])
	if !ok {
		return 0, errors.New("prepend requires a Coherence deque")
	}
	return q.offer(ctx, value, pb1.NamedQueueRequestType_OfferHead, ttl)
}

func (bq *baseQueueClient[V]) offer(ctx context.Context, value V, op pb1.NamedQueueRequestType, ttl time.Duration) (int64, error) {
	if !bq.active() {
		return 0, ErrQueueDestroyedOrReleased
	}
	if ttl < QueueExpiryNever || ttl%time.Millisecond != 0 {
		return 0, errors.New("queue TTL must be whole milliseconds, non-negative or QueueExpiryNever")
	}
	if bq.native != nil {
		cfg, _ := bq.session.sessOpts.extendQueue(bq.name)
		if ttl != 0 && !cfg.Expiry {
			return 0, ErrQueueExpiryUnsupported
		}
		var cancel context.CancelFunc
		ctx, cancel = bq.session.messagingContext(ctx)
		defer cancel()
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	} else if ttl != 0 && bq.manager.serverVersion == "14.1.2.0.10" {
		return 0, ErrQueueExpiryUnsupported
	}
	data, err := bq.valueSerializer.Serialize(value)
	if err != nil {
		return 0, err
	}
	if bq.native != nil {
		if !bq.active() {
			return 0, ErrQueueDestroyedOrReleased
		}
		index, err := bq.native.Offer(ctx, op == pb1.NamedQueueRequestType_OfferHead, data, ttl.Milliseconds())
		if errors.Is(err, extend.ErrOfferRejected) {
			return 0, ErrQueueFailedOffer
		}
		return index, err
	}
	var body proto.Message = wrapperspb.Bytes(data)
	if ttl != 0 {
		if op == pb1.NamedQueueRequestType_OfferHead {
			op = pb1.NamedQueueRequestType_ExtendedOfferHead
		} else {
			op = pb1.NamedQueueRequestType_ExtendedOfferTail
		}
		body = &pb1.OfferRequest{Value: data, Ttl: ttl.Milliseconds()}
	}
	payload, err := anypb.New(body)
	if err != nil {
		return 0, err
	}
	result, err := bq.manager.queueValue(ctx, op, bq.queueID, payload)
	if err != nil {
		return 0, err
	}
	var reply pb1.QueueOfferResult
	if err = result.UnmarshalTo(&reply); err != nil {
		return 0, getUnmarshallError("queueOfferResult", err)
	}
	// Both Java insertion methods reserve Long.MIN_VALUE for rejection.
	if !reply.Succeeded || reply.Index == math.MinInt64 {
		return 0, ErrQueueFailedOffer
	}
	return reply.Index, nil
}

func (nq *namedQueue[V]) PeekHead(ctx context.Context) (*V, error) {
	return peekOrPollHead[V](ctx, nq.baseQueueClient, pb1.NamedQueueRequestType_PeekHead)
}

func (nq *namedQueue[V]) PollHead(ctx context.Context) (*V, error) {
	return peekOrPollHead[V](ctx, nq.baseQueueClient, pb1.NamedQueueRequestType_PollHead)
}

func (nq *namedQueue[V]) AddLifecycleListener(listener QueueLifecycleListener[V]) error {
	if !nq.active() {
		return ErrQueueDestroyedOrReleased
	}

	nq.baseQueueClient.addLifecycleListener(listener)
	return nil
}

func (nq *namedQueue[V]) RemoveLifecycleListener(listener QueueLifecycleListener[V]) error {
	if !nq.active() {
		return ErrQueueDestroyedOrReleased
	}

	nq.baseQueueClient.removeLifecycleListener(listener)
	return nil
}

func peekOrPollHead[V any](ctx context.Context, bq *baseQueueClient[V], reqType pb1.NamedQueueRequestType) (*V, error) {
	if !bq.active() {
		return nil, ErrQueueDestroyedOrReleased
	}

	if bq.native != nil {
		tail := reqType == pb1.NamedQueueRequestType_PeekTail || reqType == pb1.NamedQueueRequestType_PollTail
		poll := reqType == pb1.NamedQueueRequestType_PollHead || reqType == pb1.NamedQueueRequestType_PollTail
		return bq.extendRead(ctx, tail, poll)
	}
	result, err := bq.manager.queueValue(ctx, reqType, bq.queueID, nil)
	if err != nil {
		return nil, err
	}

	var message = &pb1.OptionalValue{}
	if err = result.UnmarshalTo(message); err != nil {
		err = getUnmarshallError("optionalValue", err)
		return nil, err
	}

	// It not present nil and nil means there was no value for peek for poll
	if !message.Present {
		return nil, nil
	}

	return bq.valueSerializer.Deserialize(message.Value)
}

func (nq *namedQueue[V]) String() string {
	return fmt.Sprintf("NamedQueue{name=%s, type=%v, queueID=%v}", nq.name, nq.queueType, nq.queueID)
}

func (qt NamedQueueType) String() string {
	if qt == Queue {
		return "Queue"
	}
	if qt == PagedQueue {
		return "PagedQueue"
	}
	return "Dequeue"
}
