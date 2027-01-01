/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
)

// VerifiedExtendQueue binds an exact cache name to a Java simple queue
// or deque. Verify the POF proxy, storage owners, processors and dedicated
// cache layout on all eligible routes before opting in. Expiry additionally
// requires QueueOffer v2 and verified storage expiry behavior.
type VerifiedExtendQueue struct {
	Name   string
	Type   NamedQueueType // Queue or Dequeue
	Expiry bool
}

type extendQueuePolicy struct {
	names map[string]VerifiedExtendQueue
	err   error
}

// WithVerifiedExtendQueues reserves the supplied cache names for Java
// queues for the session lifetime. Requires TransportExtend, POF and
// WithPOFMessaging. Each acquisition also probes the existing queue index.
// Provision the queue in Java first. No index is created or replaced by Go.
func WithVerifiedExtendQueues(queues ...VerifiedExtendQueue) func(*SessionOptions) {
	p := &extendQueuePolicy{names: make(map[string]VerifiedExtendQueue, len(queues))}
	if len(queues) == 0 {
		p.err = errors.New("WithVerifiedExtendQueues requires a queue")
	}
	for _, q := range queues {
		if _, ok := p.names[q.Name]; ok || q.Name == "" || !utf8.ValidString(q.Name) || strings.TrimSpace(q.Name) != q.Name || strings.ContainsRune(q.Name, 0) || (q.Type != Queue && q.Type != Dequeue) {
			p.err = fmt.Errorf("%w: invalid or duplicate simple queue %q", ErrUnsupportedOperation, q.Name)
			break
		}
		p.names[q.Name] = q
	}
	return func(o *SessionOptions) {
		if o.extendQueues != nil {
			o.invalidTransport = true
		}
		o.extendQueues = p
	}
}

func (o *SessionOptions) extendQueue(name string) (VerifiedExtendQueue, bool) {
	if o.extendQueues == nil {
		return VerifiedExtendQueue{}, false
	}
	q, ok := o.extendQueues.names[name]
	return q, ok
}

func openExtendQueue[V any](ctx context.Context, s *Session, name string, kind NamedQueueType) (NamedQueue[V], error) {
	profile, ok := s.sessOpts.extendQueue(name)
	if !ok || profile.Type != kind || s.extend == nil {
		return nil, fmt.Errorf("%w: no verified Extend %v for %q", ErrUnsupportedOperation, kind, name)
	}
	bq := &baseQueueClient[V]{session: s, queueType: kind, name: name, mutex: &sync.RWMutex{}, valueSerializer: messageSerializer[V](s)}
	native, err := s.extend.OpenQueue(ctx, name, bq.extendEvent, func(error) { bq.extendEnd(false) })
	if err != nil {
		if errors.Is(err, extend.ErrQueueLayout) {
			return nil, errors.Join(ErrUnsupportedOperation, err)
		}
		return nil, err
	}
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	if s.IsClosed() || bq.retired || native.Closed() {
		native.Close()
		return nil, ErrMessagingDisconnected
	}
	bq.native = native
	var q interface {
		NamedQueue[V]
		queueHandle
	} = &namedQueue[V]{bq}
	if kind == Dequeue {
		q = &namedDequeue[V]{bq}
	}
	s.queues[name] = q
	return q, nil
}

func (bq *baseQueueClient[V]) extendEvent(e extend.Event) {
	if e.Destroyed {
		bq.extendEnd(true)
		return
	}
	if e.Truncated {
		bq.session.clientMutex.RLock()
		q := bq.current()
		bq.session.clientMutex.RUnlock()
		if q != nil {
			bq.generateQueueLifecycleEvent(q, QueueTruncated)
		}
	}
}

// Registry identity, rather than the reusable name or channel ID, owns
// removal. Transport failure by itself is not a destruction notification.
func (bq *baseQueueClient[V]) extendEnd(destroyed bool) {
	s := bq.session
	s.clientMutex.Lock()
	bq.retired = true
	q := bq.current()
	if q != nil && !bq.destroying {
		delete(s.queues, bq.name)
	}
	if bq.destroying && destroyed {
		bq.sawDestroy = true
	}
	pending := bq.destroying
	s.clientMutex.Unlock()
	if q != nil && destroyed && !pending {
		bq.generateQueueLifecycleEvent(q, QueueDestroyed)
	}
}

func (bq *baseQueueClient[V]) closeExtend(ctx context.Context, destroy bool) error {
	s := bq.session
	s.clientMutex.Lock()
	q := bq.current()
	if q == nil || bq.destroying {
		s.clientMutex.Unlock()
		return ErrQueueDestroyedOrReleased
	}
	if !destroy {
		delete(s.queues, bq.name)
		s.clientMutex.Unlock()
		bq.native.Close()
		bq.generateQueueLifecycleEvent(q, QueueReleased)
		return nil
	}
	bq.destroying = true
	s.clientMutex.Unlock()
	ctx, cancel := s.messagingContext(ctx)
	defer cancel()
	err := bq.native.Destroy(ctx)
	s.clientMutex.Lock()
	bq.destroying = false
	confirmed := err == nil || bq.sawDestroy
	if bq.current() != nil && (confirmed || bq.retired || bq.native.Closed()) {
		delete(s.queues, bq.name)
	}
	s.clientMutex.Unlock()
	if confirmed {
		bq.generateQueueLifecycleEvent(q, QueueDestroyed)
	}
	return err
}

func (bq *baseQueueClient[V]) extendRead(ctx context.Context, tail, poll bool) (*V, error) {
	ctx, cancel := bq.session.messagingContext(ctx)
	defer cancel()
	value, err := bq.native.Read(ctx, tail, poll)
	if err != nil || value == nil {
		return nil, err
	}
	v, err := bq.valueSerializer.Deserialize(value)
	if err != nil && poll {
		return nil, fmt.Errorf("queue element was removed but could not be decoded: %w", err)
	}
	return v, err
}
