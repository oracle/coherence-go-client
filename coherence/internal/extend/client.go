/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
)

// Client owns the logical session. A failed Session is never reset or used
// again. No channel, receive buffer, cancellation or deadline crosses sockets.
type Client struct {
	life          context.Context
	cancel        context.CancelFunc
	gate          chan struct{}
	current       atomic.Pointer[Session]
	topicConnect  func(context.Context) (*Session, error)
	topicChannels atomic.Int64
	connect       func(context.Context) (*Session, error)
	generation    uint64 // under gate
	// Set once after Open and before publishing the client. Called under
	// gate, never on the separate listener, queue or topic connections.
	OnConnectionChange func(connected bool)
}

// Handle binds a cache name across connection generations until released.
type Handle struct {
	// AssociatedKey is installed once before publishing the handle.
	AssociatedKey func([]byte) ([]byte, error)
	client        *Client
	name          string
	released      atomic.Bool
	generation    uint64 // under client gate
}

func Open(ctx context.Context, config Config) (*Client, error) {
	if err := config.validate(); err != nil {
		return nil, err
	}
	c, err := newClient(ctx, config.connect)
	if err != nil {
		return nil, err
	}
	config.topics = true
	c.topicConnect = config.connect
	return c, nil
}

// OpenMessaging still negotiates the ordinary cache profile first. An
// explicit cache refusal may be a topic-only proxy. Confirm its own pair
// of protocols. Never reinterpret TLS, timeout or framing failures.
func OpenMessaging(ctx context.Context, config Config) (*Client, error) {
	c, err := Open(ctx, config)
	if !errors.Is(err, errCacheServiceUnavailable) {
		return c, err
	}
	cache := config.connect
	config.topics = true
	probe, err := config.connect(ctx)
	if err != nil {
		return nil, err
	}
	probe.Close()
	c = clientFor(cache)
	c.topicConnect = config.connect
	return c, nil
}

func (c *Client) HasTopicChannels() bool { return !c.IsClosed() && c.topicChannels.Load() > 0 }

func clientFor(connect func(context.Context) (*Session, error)) *Client {
	life, cancel := context.WithCancel(context.Background())
	return &Client{life: life, cancel: cancel, gate: make(chan struct{}, 1), connect: connect}
}

func newClient(ctx context.Context, connect func(context.Context) (*Session, error)) (*Client, error) {
	c := clientFor(connect)
	if err := c.run(ctx, nil); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func (c *Client) IsClosed() bool { return c.life.Err() != nil }

func (c *Client) Close() {
	c.cancel()
	if s := c.current.Swap(nil); s != nil {
		s.Close()
	}
}

// Profile is empty between a detected loss and the next successful handshake.
type Profile struct {
	Generation                     uint64
	Endpoint                       string
	Messaging, Service, NamedCache int32
}

func (c *Client) Profile() Profile {
	s := c.current.Load()
	if s == nil || s.IsClosed() || c.IsClosed() {
		return Profile{}
	}
	return s.profile
}

// run serializes the entire operation, including any discovery, negotiation
// and channel acquisition, under a single caller budget. Only a subsequent
// call can initiate recovery, even for reads.
func (c *Client) run(ctx context.Context, op func(context.Context, *Session) error) error {
	return c.runOn(ctx, nil, op)
}

// Continuations cannot migrate to a replacement connection. Check under
// the same gate as dispatch, before initiating any connection recovery.
func (c *Client) runOn(ctx context.Context, previous *Session, op func(context.Context, *Session) error) error {
	select {
	case <-c.life.Done():
		return net.ErrClosed
	case <-ctx.Done():
		return contextError(ctx)
	case c.gate <- struct{}{}:
	}
	defer func() { <-c.gate }()
	if c.IsClosed() {
		return net.ErrClosed
	}
	if err := contextError(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.life, cancel)
	defer func() { stop(); cancel() }()
	s := c.current.Load()
	if previous != nil && (s != previous || previous.IsClosed()) {
		return errors.New("Extend partial result lost its original connection")
	}
	if s == nil || s.IsClosed() {
		var err error
		s, err = c.connect(ctx)
		if err != nil {
			if c.IsClosed() {
				return net.ErrClosed
			}
			return err
		}
		c.generation++
		s.profile.Generation = c.generation
		c.current.Store(s)
		if c.IsClosed() {
			s.Close()
			return net.ErrClosed
		}
		if c.generation > 1 && c.OnConnectionChange != nil {
			c.OnConnectionChange(true)
		}
	}
	if op == nil {
		return nil
	}
	err := op(ctx, s)
	c.retireClosed(s)
	if err != nil && c.IsClosed() {
		return errors.Join(net.ErrClosed, err)
	}
	return err
}

func (c *Client) retireClosed(s *Session) {
	if s.IsClosed() && c.current.CompareAndSwap(s, nil) && !c.IsClosed() && c.OnConnectionChange != nil {
		c.OnConnectionChange(false)
	}
}

func (c *Client) Ensure(ctx context.Context, name string) (*Handle, error) {
	h := &Handle{client: c, name: name}
	if err := c.run(ctx, h.bind); err != nil {
		return nil, err
	}
	return h, nil
}

func (h *Handle) bind(ctx context.Context, s *Session) error {
	if h.released.Load() {
		return ErrReleased
	}
	if h.generation == s.profile.Generation {
		if cache := s.caches[h.name]; cache == nil || cache.destroyed {
			return ErrReleased
		}
		return nil
	}
	// A local release can time out waiting behind an unrelated operation.
	// Retire that old channel before giving the name to its new owner.
	if old := s.caches[h.name]; old != nil {
		if err := old.Release(ctx); err != nil {
			return err
		}
	}
	_, err := s.Ensure(ctx, h.name)
	if err != nil {
		return err
	}
	h.generation = s.profile.Generation
	return nil
}

// Deactivate fences queued work immediately on remote destruction. The
// receive loop must never wait for the foreground connection's gate.
func (h *Handle) Deactivate() {
	h.released.Store(true)
}

func (h *Handle) Release(ctx context.Context) {
	if h.released.Swap(true) {
		return
	}
	c := h.client
	select {
	case <-c.life.Done():
		return
	case <-ctx.Done():
		return
	case c.gate <- struct{}{}:
	}
	defer func() { <-c.gate }()
	if s := c.current.Load(); s != nil && !s.IsClosed() && h.generation == s.profile.Generation {
		if err := s.caches[h.name].Release(ctx); err != nil {
			s.Close()
		}
		c.retireClosed(s)
	}
}

func (h *Handle) call(ctx context.Context, op int64, k, v []byte, ttl int64) (reply, error) {
	var r reply
	if h.released.Load() {
		return r, ErrReleased
	}
	k, err := h.key(k)
	if err != nil {
		return r, err
	}
	err = h.client.run(ctx, func(ctx context.Context, s *Session) error {
		if err := h.bind(ctx, s); err != nil {
			return err
		}
		if h.released.Load() {
			return ErrReleased
		}
		var err error
		r, err = s.caches[h.name].callTTL(ctx, op, k, v, ttl)
		return err
	})
	return r, err
}

func (h *Handle) Lookup(ctx context.Context, k []byte) ([]byte, bool, error) {
	r, err := h.call(ctx, getAll, k, nil, 0)
	return r.value.Bytes(), r.found, err
}

func (h *Handle) Put(ctx context.Context, k, v []byte) ([]byte, error) {
	r, err := h.call(ctx, put, k, v, 0)
	return r.value.Bytes(), err
}

func (h *Handle) Remove(ctx context.Context, k []byte) ([]byte, error) {
	r, err := h.call(ctx, remove, k, nil, 0)
	return r.value.Bytes(), err
}
