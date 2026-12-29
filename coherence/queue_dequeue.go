/*
 * Copyright (c) 2024, 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"

	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

var (
	_ NamedDequeue[string] = &namedDequeue[string]{}
)

type NamedDequeue[V any] interface {
	NamedQueue[V]

	// OfferHead inserts the specific value at the head of this queue if it is possible to do
	// so immediately without violating capacity restrictions. If queue is full then
	// [ErrQueueFailedCapacity] is returned, if error is nil the element was added to the queue.
	OfferHead(ctx context.Context, value V) error

	// PollTail retrieves and removes the tail of this queue. If error is nil and the returned
	// value and error is nil this means that there was no entry on the head of the queue.
	PollTail(ctx context.Context) (*V, error)

	// PeekTail retrieves, but does not remove, the tail of this queue. If error is nil and nil value
	// return then there is no entry on the tail of the queue.
	PeekTail(ctx context.Context) (*V, error)
}

type namedDequeue[V any] struct {
	*baseQueueClient[V]
}

func GetNamedDeQueue[V any](ctx context.Context, session *Session, queueName string) (NamedDequeue[V], error) {
	q, err := getQueue[V](ctx, session, queueName, Dequeue)
	if err != nil {
		return nil, err
	}
	return q.(NamedDequeue[V]), nil
}

func (nd *namedDequeue[V]) Clear(ctx context.Context) error {
	if !nd.active() {
		return ErrQueueDestroyedOrReleased
	}

	return nd.manager.genericQueueRequest(ctx, pb1.NamedQueueRequestType_Clear, nd.queueID)
}

func (nd *namedDequeue[V]) Destroy(ctx context.Context) error {
	if !nd.active() {
		return ErrQueueDestroyedOrReleased
	}

	return releaseInternal(ctx, nd.baseQueueClient, true)
}

func (nd *namedDequeue[V]) IsEmpty(ctx context.Context) (bool, error) {
	if !nd.active() {
		return false, ErrQueueDestroyedOrReleased
	}

	return nd.manager.genericBoolValueQueue(ctx, pb1.NamedQueueRequestType_IsEmpty, nd.queueID)
}

func (nd *namedDequeue[V]) IsReady(ctx context.Context) (bool, error) {
	if !nd.active() {
		return false, ErrQueueDestroyedOrReleased
	}

	return nd.manager.genericBoolValueQueue(ctx, pb1.NamedQueueRequestType_IsReady, nd.queueID)
}

func (nd *namedDequeue[V]) Release() {
	_ = releaseInternal[V](context.Background(), nd.baseQueueClient, false)
}

func (nd *namedDequeue[V]) Size(ctx context.Context) (int32, error) {
	if !nd.active() {
		return 0, ErrQueueDestroyedOrReleased
	}

	return nd.manager.sizeQueue(ctx, nd.queueID)
}

func (nd *namedDequeue[V]) AddLifecycleListener(listener QueueLifecycleListener[V]) error {
	if !nd.active() {
		return ErrQueueDestroyedOrReleased
	}

	nd.baseQueueClient.addLifecycleListener(listener)
	return nil
}

func (nd *namedDequeue[V]) RemoveLifecycleListener(listener QueueLifecycleListener[V]) error {
	if !nd.active() {
		return ErrQueueDestroyedOrReleased
	}

	nd.baseQueueClient.removeLifecycleListener(listener)
	return nil
}

func (nd *namedDequeue[V]) OfferTail(ctx context.Context, value V) error {
	return offerInternal[V](ctx, nd.baseQueueClient, value, pb1.NamedQueueRequestType_OfferTail)
}

func (nd *namedDequeue[V]) PeekHead(ctx context.Context) (*V, error) {
	return peekOrPollHead[V](ctx, nd.baseQueueClient, pb1.NamedQueueRequestType_PeekHead)
}

func (nd *namedDequeue[V]) PollHead(ctx context.Context) (*V, error) {
	return peekOrPollHead[V](ctx, nd.baseQueueClient, pb1.NamedQueueRequestType_PollHead)
}

func (nd *namedDequeue[V]) OfferHead(ctx context.Context, value V) error {
	return offerInternal[V](ctx, nd.baseQueueClient, value, pb1.NamedQueueRequestType_OfferHead)
}

func (nd *namedDequeue[V]) PollTail(ctx context.Context) (*V, error) {
	return peekOrPollHead[V](ctx, nd.baseQueueClient, pb1.NamedQueueRequestType_PollTail)
}

func (nd *namedDequeue[V]) PeekTail(ctx context.Context) (*V, error) {
	return peekOrPollHead[V](ctx, nd.baseQueueClient, pb1.NamedQueueRequestType_PeekTail)
}

func (nd *namedDequeue[V]) GetName() string {
	return nd.name
}

func (nd *namedDequeue[V]) GetType() NamedQueueType {
	return Dequeue
}
