/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"sync"
	"time"

	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc/connectivity"
)

// ErrListenerUnavailable indicates a gap in the cache event stream. The
// client does not replay operations whose outcome is unknown.
var ErrListenerUnavailable = errors.New("cache listener stream unavailable")

// One owner per v1 cache service, v0 Events stream or Extend watcher. Views have their
// own independent lifecycle. The receiver must exit before its replacement
// starts, even when the transport reconnects before Recv reports EOF.
type listenerRecovery struct {
	session *Session
	mu      sync.Mutex
	stream  *listenerStream
	cancel  context.CancelFunc
	gap     chan struct{}
	stopped bool
	attempt context.CancelFunc
}

type listenerHandle interface {
	markDestroyed()
	listenerState() *listenerSet
	listenerActive() bool
	listenerGap()
	listenerReady()
	restorePrimes(context.Context) error
	restoreLegacy(context.Context) (*listenerStream, context.CancelFunc, error)
}

func (bc *baseClient[K, V]) listenerState() *listenerSet { return bc.listeners.set }

func (bc *baseClient[K, V]) listenerActive() bool {
	return !bc.released.Load() && !bc.destroyed.Load()
}

func (s *Session) listenerHandles() []listenerHandle {
	s.clientMutex.RLock()
	defer s.clientMutex.RUnlock()
	clients := make([]listenerHandle, 0, len(s.maps)+len(s.caches))
	for _, handles := range []map[string]any{s.maps, s.caches} {
		for _, client := range handles {
			if h := client.(listenerHandle); h.listenerActive() {
				clients = append(clients, h)
			}
		}
	}
	return clients
}

func (r *listenerRecovery) start(s *Session, stream *listenerStream, cancel context.CancelFunc, legacy listenerHandle) {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		cancel()
		return
	}
	r.stream, r.cancel, r.session = stream, cancel, s
	r.mu.Unlock()
	go r.run(legacy)
}

func (r *listenerRecovery) availableLocked() bool {
	if r.gap != nil || r.stopped {
		return false
	}
	if r.stream != nil {
		select {
		case <-r.stream.done:
			return false
		default:
		}
	}
	return true
}

func (r *listenerRecovery) available() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.availableLocked()
}

func (r *listenerRecovery) disconnect() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stream == nil || r.stopped {
		return
	}
	if r.gap == nil {
		r.gap = make(chan struct{})
	}
	if r.attempt != nil {
		r.attempt()
	}
	r.cancel()
}

// Interrupt a blocked ACK before waiting for mapMutex in Release or Close.
func (r *listenerRecovery) interrupt() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.attempt != nil {
		r.attempt()
	}
}

func (r *listenerRecovery) stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.stopped {
		r.stopped = true
		if r.cancel != nil {
			r.cancel()
		}
		if r.attempt != nil {
			r.attempt()
		}
		if r.gap != nil {
			close(r.gap)
			r.gap = nil
		}
	}
}

func (r *listenerRecovery) run(legacy listenerHandle) {
	s := r.session
	for {
		<-r.stream.done
		r.disconnect()
		if s.IsClosed() {
			return
		}
		if legacy != nil {
			legacy.listenerGap()
		} else {
			for _, h := range s.listenerHandles() {
				h.listenerGap()
			}
		}
		for delay := 100 * time.Millisecond; ; delay = min(2*delay, 5*time.Second) {
			r.mu.Lock()
			if r.stopped || s.IsClosed() {
				r.mu.Unlock()
				return
			}
			stopped := r.gap
			r.mu.Unlock()
			select {
			case <-stopped:
				return
			case <-time.After(delay):
			}
			if s.extend == nil && s.conn.GetState() != connectivity.Ready {
				continue
			}
			if err := r.restore(legacy); err == nil {
				break
			} else if !s.IsClosed() {
				logMessage(WARNING, "session %s listener recovery: %v", s.sessionID, err)
				if legacy == nil && missingV1Service(err) {
					// A replacement proxy without the negotiated service
					// cannot resume a v1 session. Never downgrade it.
					s.Close()
					return
				}
			}
		}
	}
}

// Serialize against handle construction and release. Never hold a callback
// or dispatch lock while waiting for a registration or a cache ID.
func (r *listenerRecovery) restore(legacy listenerHandle) error {
	s := r.session
	s.mapMutex.Lock()
	defer s.mapMutex.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), s.GetRequestTimeout())
	defer cancel()
	r.mu.Lock()
	if r.stopped || s.IsClosed() {
		r.mu.Unlock()
		return ErrClosed
	}
	r.attempt = cancel
	r.mu.Unlock()
	defer func() { r.mu.Lock(); r.attempt = nil; r.mu.Unlock() }()
	clients := []listenerHandle{legacy}
	if legacy == nil {
		clients = s.listenerHandles()
	}
	sets := make(map[*listenerSet]struct{})
	for _, client := range clients {
		client.listenerGap()
		set := client.listenerState()
		if _, ok := sets[set]; ok {
			continue
		}
		select {
		case set.changes <- struct{}{}:
			defer func() { <-set.changes }()
		case <-ctx.Done():
			return ctx.Err()
		}
		sets[set] = struct{}{}
	}
	var stream *listenerStream
	var closeStream context.CancelFunc
	var err error
	if legacy != nil {
		stream, closeStream, err = legacy.restoreLegacy(ctx)
	} else {
		stream, closeStream, err = s.restoreCacheStream(ctx, sets)
	}
	if stream == nil {
		return err
	}
	if err == nil {
		for _, client := range clients {
			if err = client.restorePrimes(ctx); err != nil {
				break
			}
		}
	}
	r.mu.Lock()
	if err == nil {
		err = ctx.Err()
	}
	if err == nil && !r.stopped && !s.IsClosed() {
		select {
		case <-stream.done:
			err = stream.err
		default:
			r.stream, r.cancel = stream, closeStream
			close(r.gap)
			r.gap = nil
			r.mu.Unlock()
			for _, client := range clients {
				client.listenerReady()
			}
			return nil
		}
	}
	r.mu.Unlock()
	closeStream()
	<-stream.done
	if err == nil {
		return ErrClosed
	}
	return err
}

// The set of live names, rather than the last attempt's partial ID map,
// determines which IDs and subscriptions the replacement must establish.
func (s *Session) restoreCacheStream(ctx context.Context, sets map[*listenerSet]struct{}) (*listenerStream, context.CancelFunc, error) {
	m := s.v1StreamManagerCache
	if err := m.openStream(ctx); err != nil {
		return nil, nil, err
	}
	stream := m.eventStream
	for set := range sets {
		req, err := m.newEnsureCacheRequest(set.name)
		if err != nil {
			return &stream.listenerStream, stream.cancel, err
		}
		result, err := m.cacheResponse(ctx, req, pb.NamedCacheRequestType_EnsureCache)
		if err != nil {
			return &stream.listenerStream, stream.cancel, err
		}
		s.cacheIDMap.Add(set.name, result.CacheId)
	}
	for set := range sets {
		for _, w := range set.routes {
			w.restoreFlags()
			if err := w.change(ctx, m, set.name, true); err != nil {
				return &stream.listenerStream, stream.cancel, err
			}
		}
	}
	return &stream.listenerStream, stream.cancel, nil
}

func (bc *baseClient[K, V]) restoreLegacy(ctx context.Context) (*listenerStream, context.CancelFunc, error) {
	if bc.extend != nil {
		return bc.restoreExtend(ctx)
	}
	old := bc.eventManager
	manager, err := startMapEvents(context.Background(), old.namedMap, bc, nil, ctx)
	if err != nil {
		return nil, nil, err
	}
	stream := &manager.eventStream.listenerStream
	bc.mutex.Lock()
	old.mutex.RLock()
	for _, listener := range old.lifecycleListeners {
		manager.addLifecycleListener(*listener)
	}
	old.mutex.RUnlock()
	bc.eventManager = manager
	bc.mutex.Unlock()
	for _, w := range bc.listeners.set.routes {
		group := &listenerGroup[K, V]{key: w.key, filter: w.filter, filterID: w.filterID}
		w.restoreFlags()
		op, err := manager.sendListener(group, true, w.installed.lite, false)
		if err == nil {
			err = op.wait(ctx)
		}
		if err != nil {
			return stream, manager.close, err
		}
	}
	return stream, manager.close, nil
}

func (s *Session) recoveries() []*listenerRecovery {
	if s.v1StreamManagerCache != nil {
		return []*listenerRecovery{&s.cacheRecovery}
	}
	var result []*listenerRecovery
	for _, client := range s.listenerHandles() {
		result = append(result, client.listenerState().recovery)
	}
	return result
}

// A failed registration leaves the session alive. If the connection drops
// again while waiting, let the transport watcher drive the next reconnect.
func (s *Session) waitForListeners() bool {
	for _, r := range s.recoveries() {
		for {
			r.mu.Lock()
			gap := r.gap
			r.mu.Unlock()
			if gap == nil {
				break
			}
			select {
			case <-gap:
			case <-time.After(100 * time.Millisecond):
				if s.conn.GetState() != connectivity.Ready || s.IsClosed() {
					return false
				}
			}
		}
	}
	return !s.IsClosed() && s.conn.GetState() == connectivity.Ready
}

// A read started during a gap or completed on a later generation must
// never warm the near cache. Local access is gated only for its duration,
// without holding the recovery lock over a network call.
func (bc *baseClient[K, V]) nearGeneration() *listenerStream {
	if bc.nearCache == nil {
		return nil
	}
	r := bc.listeners.set.recovery
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.availableLocked() {
		return nil
	}
	return r.stream
}

func (bc *baseClient[K, V]) withNearCache(generation *listenerStream, op func()) {
	if generation == nil {
		return
	}
	r := bc.listeners.set.recovery
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stream == generation && r.availableLocked() && !bc.released.Load() {
		op()
	}
}
