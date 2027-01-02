/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"sync"

	"google.golang.org/grpc/connectivity"
)

// Each view has its own stream. A channel outage can interrupt several
// receivers in any order. Serialize withdrawal, never application code.
type sessionFronts struct {
	sync.Mutex
	views map[sessionView]struct{}
}
type sessionView interface{ withdraw() }

func (c *ContinuousQueryCache[K, V]) withdraw() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bc.session.IsClosed() {
		c.terminateLocked(ViewClosed, ErrClosed)
	} else if c.active != nil && c.status.State == ViewReady {
		c.active.retireLocked(ErrListenerUnavailable)
	}
}

func (s *Session) trackView(v sessionView) func() {
	f := &s.fronts
	f.Lock()
	if f.views == nil {
		f.views = make(map[sessionView]struct{})
	}
	f.views[v] = struct{}{}
	f.Unlock()
	return func() {
		f.Lock()
		delete(f.views, v)
		f.Unlock()
	}
}

// A reset may reach the consumer before the gRPC connectivity watcher
// runs. Join an in-progress withdrawal or initiate it on observed loss.
// A stream-local reset on an otherwise live connection stays local.
func (s *Session) withdrawFronts(reset bool) {
	f := &s.fronts
	f.Lock()
	defer f.Unlock()
	if reset && (s.conn == nil || s.conn.GetState() == connectivity.Ready) {
		return
	}
	if !s.IsClosed() {
		for _, r := range s.recoveries() {
			r.disconnect()
		}
		for _, h := range s.listenerHandles() {
			h.listenerGap()
		}
	}
	for v := range f.views {
		v.withdraw()
	}
}

// Extend observes foreground losses at exchange boundaries. Changes
// alternate, so one counter is enough even when a callback blocks or
// makes a reentrant call. The socket gate never waits for user code.
func (s *Session) extendTransition(connected bool) {
	event := Disconnected
	if connected {
		event = Reconnected
	}
	s.lifecycleMutex.Lock()
	defer s.lifecycleMutex.Unlock()
	if s.IsClosed() {
		return
	}
	s.pendingTransitions++
	if s.pendingTransitions == 1 {
		go s.deliverTransitions(event)
	}
}

func (s *Session) deliverTransitions(event SessionLifecycleEventType) {
	for !s.IsClosed() {
		s.dispatch(event, func() SessionLifecycleEvent { return newSessionLifecycleEvent(s, event) })
		s.lifecycleMutex.Lock()
		s.pendingTransitions--
		pending := s.pendingTransitions
		s.lifecycleMutex.Unlock()
		if pending == 0 {
			return
		}
		if event == Disconnected {
			event = Reconnected
		} else {
			event = Disconnected
		}
	}
}
