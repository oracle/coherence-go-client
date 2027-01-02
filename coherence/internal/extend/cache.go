/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// ErrUncertain marks a mutation that may have reached storage. The caller
// must reconcile state before deciding whether another write is appropriate.
var ErrUncertain = errors.New("mutation outcome is unknown")
var errCacheServiceUnavailable = errors.New("Extend cache service unavailable")
var ErrReleased = errors.New("Extend cache was released")

// Session owns one TCP connection. This profile serializes requests across
// channels. A failed exchange retires the connection, including late replies.
type Session struct {
	profile    Profile
	ns         bool
	redirected bool
	identity   []byte
	conn       net.Conn
	in         *bufio.Reader
	closed     chan struct{}
	once       sync.Once
	gate       chan struct{}
	// Protected by gate, including cache acquisition and release.
	next      int64
	serviceID int64
	caches    map[string]*Cache
	retired   []int64
}

// Keep both context cancellation and an application-supplied cause visible.
func contextError(ctx context.Context) error {
	cause := context.Cause(ctx)
	if cause != nil && !errors.Is(cause, ctx.Err()) {
		return errors.Join(ctx.Err(), cause)
	}
	return cause
}

// IsClosed includes connections retired after a failed exchange.
func (s *Session) IsClosed() bool {
	select {
	case <-s.closed:
		return true
	default:
		return false
	}
}

func (s *Session) serviceVersion() int64 { return int64(s.profile.Service) }

func (s *Session) cacheVersion() int64 { return int64(s.profile.NamedCache) }

type Cache struct {
	session   *Session
	name      string
	id        int64
	destroyed bool
	pageEpoch atomic.Uint64
}

// Dial accepts only an explicit numeric loopback endpoint.
func Dial(ctx context.Context, addr netip.AddrPort) (*Session, error) {
	if !addr.Addr().IsLoopback() || addr.Port() == 0 {
		return nil, errors.New("expected loopback Extend address and port")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return (Config{Address: addr.String()}).connect(ctx)
}

func newSession(c net.Conn) *Session {
	return &Session{
		conn: c, in: bufio.NewReader(c), closed: make(chan struct{}),
		gate: make(chan struct{}, 1), caches: make(map[string]*Cache),
	}
}

func (s *Session) open(ctx context.Context, cfg Config, redirected bool) error {
	s.next++
	m, err := connectRequest(s.next, cfg, s.ns, redirected)
	if err != nil {
		return err
	}
	open, err := s.exchange(ctx, m, 0, 0, messaging, nil, false)
	if err != nil {
		return fmt.Errorf("open connection: %w", err)
	}
	if cfg.topics && (open.cacheVersion != 0 || open.serviceVersion != 0) {
		return fmt.Errorf("unexpected cache negotiation on topic connection: %w", errWire)
	}
	s.next++
	m = request(0, openChannel, messaging, s.next)
	protocol, receiver := "CacheServiceProtocol", "CacheServiceProxy"
	if s.ns {
		protocol, receiver = "NameServiceProtocol", "NameService"
	} else if cfg.topics {
		protocol, receiver = "TopicServiceProtocol", "TopicServiceProxy"
	}
	if err = m.field(1, protocol); err != nil {
		return err
	}
	if err = m.field(2, receiver); err != nil {
		return err
	}
	m.token(3, s.identity)
	r, err := s.exchange(ctx, m, 0, openChannelResponse, messaging, nil, false)
	if err != nil {
		if !s.ns && !cfg.topics && errors.Is(err, errRejected) {
			err = errors.Join(errCacheServiceUnavailable, err)
		}
		return fmt.Errorf("open %s: %w", protocol, err)
	}
	if !s.ns && !cfg.topics {
		s.profile.Messaging, s.profile.Service = messaging, serviceCurrent
		if open.serviceVersion != 0 {
			s.profile.Service = open.serviceVersion
		}
		s.profile.NamedCache = namedCacheCurrent
		if open.cacheVersion != 0 {
			s.profile.NamedCache = open.cacheVersion
		}
	}
	s.serviceID = r.channel
	return nil
}

func (s *Session) Close() {
	s.once.Do(func() {
		close(s.closed)
		// Do not wait on a TLS close_notify when a writer is stalled.
		conn := s.conn
		if secure, ok := conn.(*tls.Conn); ok {
			conn = secure.NetConn()
		}
		_ = conn.Close()
	})
}

func (s *Session) acquire(ctx context.Context) error {
	select {
	case <-s.closed:
		return net.ErrClosed
	case <-ctx.Done():
		return contextError(ctx)
	case s.gate <- struct{}{}:
	}
	if err := contextError(ctx); err != nil {
		s.unlock()
		return err
	}
	select {
	case <-s.closed:
		s.unlock()
		return net.ErrClosed
	default:
		return nil
	}
}

func (s *Session) unlock() { <-s.gate }

func (s *Session) exchange(ctx context.Context, m message, ch, kind, version int64, key []byte, mutation bool) (reply, error) {
	return s.exchangeWith(ctx, m, kind, mutation, func(frame []byte) (reply, error) {
		return decodeResponse(frame, ch, kind, version, s.next, key, s.ns, s.redirected)
	})
}

func (s *Session) exchangeWith(ctx context.Context, m message, kind int64, mutation bool, decodeFrame func([]byte) (reply, error)) (reply, error) {
	b, err := m.frame()
	if err != nil {
		return reply{}, err
	}
	if err = contextError(ctx); err != nil {
		return reply{}, err
	}
	deadline := time.Now().Add(10 * time.Second)
	if t, ok := ctx.Deadline(); ok && t.Before(deadline) {
		deadline = t
	}
	if err = s.conn.SetDeadline(deadline); err != nil {
		s.Close()
		return reply{}, err
	}
	// Join any running callback before a later operation can set its deadline.
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		if err := s.conn.SetDeadline(time.Now()); err != nil {
			s.Close()
		}
		close(done)
	})
	defer func() {
		if !stop() {
			<-done
		}
	}()
	var result reply
	if err = contextError(ctx); err != nil {
		return reply{}, err
	}
	n, err := s.conn.Write(b)
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	if err == nil && kind != notifyClosed {
		var frame []byte
		frame, err = s.readResponse()
		if err == nil {
			result, err = decodeFrame(frame)
		}
	}
	if err == nil {
		return result, nil
	}
	s.Close()
	if ctx.Err() != nil {
		err = contextError(ctx)
	} else if t, ok := ctx.Deadline(); ok && !time.Now().Before(t) {
		// The socket deadline may fire before the context timer.
		err = errors.Join(context.DeadlineExceeded, err)
	}
	// A TLS write error can report zero plaintext bytes after a partial record.
	if _, secure := s.conn.(*tls.Conn); mutation && (n > 0 || secure) && !errors.Is(err, errRejected) {
		err = fmt.Errorf("%w: %w", ErrUncertain, err)
	}
	return reply{}, err
}

func (s *Session) readFrame() ([]byte, error) {
	n, err := readPacked(s.in, 32)
	if err != nil {
		return nil, err
	}
	if n < 1 || n > maxFrame {
		return nil, errWire
	}
	b := make([]byte, n)
	_, err = io.ReadFull(s.in, b)
	return b, err
}

func (s *Session) Ensure(ctx context.Context, name string) (*Cache, error) {
	if name == "" {
		return nil, errors.New("empty cache name")
	}
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.unlock()
	if c := s.caches[name]; c != nil {
		return c, nil
	}
	s.next++
	m := request(s.serviceID, ensureCache, s.serviceVersion(), s.next)
	if err := m.field(1, name); err != nil {
		return nil, err
	}
	m.serviceTrace(ctx, s.serviceVersion())
	r, err := s.exchange(ctx, m, s.serviceID, 0, s.serviceVersion(), nil, false)
	if err != nil {
		return nil, err
	}

	raw := strings.TrimSuffix(strings.TrimPrefix(r.uri, "channel:"), "#NamedCacheProtocol")
	id, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || id <= 0 || id == s.serviceID || r.uri != fmt.Sprintf("channel:%d#NamedCacheProtocol", id) {
		s.Close()
		return nil, fmt.Errorf("%w: cache channel URI", errWire)
	}
	for _, other := range s.caches {
		if other.id == id {
			s.Close()
			return nil, errWire
		}
	}
	s.next++
	m = request(0, acceptChannel, messaging, s.next)
	m.ints(1, pofInt32, id)
	m.token(2, s.identity)
	r, err = s.exchange(ctx, m, 0, acceptChannelResponse, messaging, nil, false)
	if err != nil {
		s.Close()
		return nil, err
	}
	if r.channel != id {
		s.Close()
		return nil, fmt.Errorf("%w: wrong channel accepted", errWire)
	}
	// Only successful acceptance transfers a reused number to its new owner.
	if i := slices.Index(s.retired, id); i >= 0 {
		s.retired = slices.Delete(s.retired, i, i+1)
	}
	c := &Cache{session: s, name: name, id: id}
	s.caches[name] = c
	return c, nil
}

// Release closes the channel for every alias without destroying cache data.
// A stale alias cannot release its replacement.
func (c *Cache) Release(ctx context.Context) error {
	s := c.session
	if err := s.acquire(ctx); err != nil {
		return err
	}
	defer s.unlock()
	if c.destroyed && s.caches[c.name] == c {
		delete(s.caches, c.name)
		return nil
	}
	if s.caches[c.name] != c {
		return nil
	}
	var m message
	m.ints(0, notifyClosed, messaging, 0, pofInt32, c.id)
	_, err := s.exchange(ctx, m, 0, notifyClosed, messaging, nil, false)
	if err == nil {
		s.retire(c)
	}
	return err
}

// A final close or truncate may trail unrelated replies. Remember recent
// channels on this connection only. Older unknown IDs still fail closed.
const maxRetiredChannels = 256

func (s *Session) retire(c *Cache) {
	c.pageEpoch.Add(1)
	delete(s.caches, c.name)
	if len(s.retired) == maxRetiredChannels {
		s.retired = slices.Delete(s.retired, 0, 1)
	}
	s.retired = append(s.retired, c.id)
}

// All keys and values are complete external frames from the session's
// ordinary POF key and value serializers. A mapped null has its own frame.
func (c *Cache) Lookup(ctx context.Context, key []byte) ([]byte, bool, error) {
	r, err := c.call(ctx, getAll, key, nil)
	return r.value.Bytes(), r.found, err
}

func (c *Cache) Put(ctx context.Context, key, value []byte) ([]byte, error) {
	r, err := c.call(ctx, put, key, value)
	return r.value.Bytes(), err
}

func (c *Cache) Remove(ctx context.Context, key []byte) ([]byte, error) {
	r, err := c.call(ctx, remove, key, nil)
	return r.value.Bytes(), err
}

func (c *Cache) call(ctx context.Context, op int64, k, v []byte) (reply, error) {
	return c.callTTL(ctx, op, k, v, 0)
}
func (c *Cache) callTTL(ctx context.Context, op int64, k, v []byte, ttl int64) (reply, error) {
	s := c.session
	if err := s.acquire(ctx); err != nil {
		return reply{}, err
	}
	defer s.unlock()
	if s.caches[c.name] != c {
		return reply{}, ErrReleased
	}
	if len(k) == 0 {
		return reply{}, errors.New("missing POF key")
	}
	if op == put && len(v) == 0 {
		return reply{}, errors.New("missing POF value")
	}
	s.next++
	m := request(c.id, op, s.cacheVersion(), s.next)
	var expected []byte
	if op == getAll {
		expected = k
		if err := m.field(1, []any{pof.Binary(k)}); err != nil {
			return reply{}, err
		}
	} else {
		if err := m.field(1, pof.Binary(k)); err != nil {
			return reply{}, err
		}
		if op == put {
			if err := m.field(2, pof.Binary(v)); err != nil {
				return reply{}, err
			}
			if ttl != 0 {
				m.ints(3, pofInt64, ttl)
			}
			m.ints(4, pofTrue) // ReturnRequired
		} else {
			m.ints(2, pofTrue) // Remove.ReturnRequired
		}
	}
	m.cacheTrace(ctx, op, s.cacheVersion())
	return s.exchange(ctx, m, c.id, 0, s.cacheVersion(), expected, op != getAll)
}
