/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
)

func (bc *baseClient[K, V]) destroyV1(ctx context.Context) error {
	ctx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	if err := bc.ensureClientConnectionContext(ctx); err != nil {
		return err
	}
	set := bc.listeners.set
	if !set.destroying.CompareAndSwap(false, true) {
		return errors.New("cache destroy already in progress")
	}
	defer set.destroying.Store(false)
	defer bc.session.fenceNear(bc.name)()
	return bc.session.v1StreamManagerCache.destroyCache(ctx, bc.name, bc)
}

// Destroyed is unsolicited and can precede even a failed Destroy. Only the
// matching request ID can complete the operation. Do not lock the handle
// registry across the wait or replay a destroy after a stream interruption.
func (m *streamManagerV1) destroyCache(ctx context.Context, name string, owner listenerHandle) error {
	ctx, cancel := m.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}

	req, id, err := m.destroyRequest(name, owner)
	if err != nil {
		return err
	}
	m.session.debugConnection("id: %v submit request: Destroy %v", req.Id, req)
	op, err := m.sendForAck(ctx, req, pb.NamedCacheRequestType_Destroy)
	if err != nil {
		return err
	}
	if err = op.wait(ctx); err != nil {
		return err
	}

	// A late or omitted event must not leave a successfully destroyed
	// handle usable. A replacement stream may have reused the numeric ID.
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	if op.stream == &m.eventStream.listenerStream {
		m.session.cacheDestroyed(name, id)
	}
	return nil
}

// Capture the cache ID and allocate the request in the same generation.
func (m *streamManagerV1) destroyRequest(name string, owner listenerHandle) (*pb.ProxyRequest, int32, error) {
	m.mutex.RLock()
	defer m.mutex.RUnlock()
	if !m.session.cacheRecovery.available() {
		return nil, 0, ErrListenerUnavailable
	}
	id := m.session.getCacheID(name)
	if owner != nil && !owner.listenerActive() {
		return nil, 0, ErrReleased
	}
	if id == nil {
		return nil, 0, getCacheIDMessage(name)
	}
	message, err := newNamedCacheRequest(id, pb.NamedCacheRequestType_Destroy, nil)
	if err != nil {
		return nil, 0, err
	}
	return m.newProxyRequest(message), *id, nil
}

// NamedMap and NamedCache share one v1 ID. Retire both exactly once before
// dispatching user code, whether the event or the completion arrives first.
func (s *Session) cacheDestroyed(name string, id int32) {
	s.clientMutex.Lock()
	current := s.getCacheID(name)
	if current == nil || *current != id {
		s.clientMutex.Unlock()
		return
	}
	handles := [...]any{s.caches[name], s.maps[name]}
	for _, h := range handles {
		if h != nil {
			h.(listenerHandle).markDestroyed()
		}
	}
	delete(s.maps, name)
	delete(s.caches, name)
	s.cacheIDMap.Remove(name)
	s.clientMutex.Unlock()

	// A callback can reopen the cache or wait for the Destroy caller.
	// Neither it nor a pending listener ACK may stall the response loop.
	for _, h := range handles {
		if client, ok := h.(EventSubmitter); ok {
			client.generateMapLifecycleEvent(h, Destroyed)
		}
	}
}

func (bc *baseClient[K, V]) markDestroyed() {
	bc.destroyed.Store(true)
	bc.released.Store(true)
	bc.listenerGap()
}
