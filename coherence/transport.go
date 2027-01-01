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
	"net"
	"net/netip"
	"strings"

	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
)

// Transport selects one wire protocol for the lifetime of a Session.
type Transport string

const (
	// TransportGRPC is the default, with the usual gRPC v1/v0 negotiation.
	TransportGRPC Transport = "grpc"
	// TransportExtend selects the experimental loopback POF cache profile.
	TransportExtend Transport = "extend"
)

var (
	// ErrUnsupportedOperation indicates that the selected adapter cannot
	// perform the operation or honor a requested option. No fallback occurs.
	ErrUnsupportedOperation = errors.New("unsupported operation for the selected transport")

	// ErrUncertainMutation means an Extend mutation may have reached storage.
	// Reconcile with the server before deciding whether to write again.
	ErrUncertainMutation = extend.ErrUncertain
)

// WithTransport selects a provider once. Omitting it selects [TransportGRPC].
// Extend requires [WithAddress] with a numeric loopback address and port,
// [WithPlainText] and WithFormat("pof"). It does not use the gRPC resolver.
func WithTransport(t Transport) func(*SessionOptions) {
	return func(o *SessionOptions) {
		if o.transport != "" || (t != TransportGRPC && t != TransportExtend) {
			o.invalidTransport = true
			return
		}
		o.transport = t
	}
}

func (o *SessionOptions) validateTransport() error {
	if o.invalidTransport {
		return errors.New("select grpc or extend at most once with WithTransport")
	}
	if o.transport != TransportExtend {
		return nil
	}
	if o.Format != "pof" {
		return fmt.Errorf("%w: Extend requires WithFormat(\"pof\")", ErrInvalidFormat)
	}
	if !o.PlainText || o.TlSConfig != nil || o.IgnoreInvalidCerts || o.ClientCertPath != "" || o.ClientKeyPath != "" || o.CaCertPath != "" {
		return fmt.Errorf("%w: loopback Extend requires explicit plaintext without TLS options", ErrUnsupportedOperation)
	}
	if o.Scope != "" || o.JSONNumbers || o.POFMessaging || o.interceptors != nil || o.verifiedExpiry != nil ||
		o.ReadyTimeout != 0 || o.DisconnectTimeout != 0 {
		return fmt.Errorf("%w: Extend accepts only address, plaintext, POF format and registry, and request timeout", ErrUnsupportedOperation)
	}
	if o.Address == "" {
		return errors.New("Extend requires an explicit numeric loopback address and port")
	}
	return nil
}

// GetTransport returns the provider selected when the session was created.
func (s *Session) GetTransport() Transport {
	if s.sessOpts != nil && s.sessOpts.transport != "" {
		return s.sessOpts.transport
	}
	return TransportGRPC
}

// SessionCapabilities describes the negotiated cache protocols and the
// operations implemented by the selected client adapter. This snapshot
// cannot establish storage readiness, eligibility for a specific TTL or
// the availability of optional server features. MessagingVersion is the
// Extend connection protocol. NamedCacheVersion is also Extend-specific.
type SessionCapabilities struct {
	Transport           Transport
	CacheServiceVersion int32
	MessagingVersion    int32
	NamedCacheVersion   int32
	SingleEntry         bool // Get, Lookup, GetOrDefault, ContainsKey, Put and Remove
	Bulk                bool
	SinglePutExpiry     bool // Nonzero TTL on PutWithExpiry
	Queries             bool
	EntryProcessors     bool
	Aggregations        bool
	MapListeners        bool
	NearCache           bool
	Destroy             bool
}

// Capabilities returns a value snapshot. Closed sessions advertise no operations.
func (s *Session) Capabilities() SessionCapabilities {
	c := SessionCapabilities{Transport: s.GetTransport()}
	if s.IsClosed() {
		return c
	}
	if c.Transport == TransportExtend {
		if s.extend != nil {
			c.MessagingVersion, c.CacheServiceVersion, c.NamedCacheVersion = s.extend.Versions()
			c.SingleEntry = true
		}
		return c
	}
	return SessionCapabilities{
		Transport: TransportGRPC, CacheServiceVersion: s.GetProtocolVersion(),
		SingleEntry: true, Bulk: true, SinglePutExpiry: true, Queries: true,
		EntryProcessors: true, Aggregations: true, MapListeners: true,
		NearCache: true, Destroy: true,
	}
}

func (s *Session) openExtend(ctx context.Context) (*Session, error) {
	addr, err := netip.ParseAddrPort(s.sessOpts.Address)
	if err != nil {
		return nil, fmt.Errorf("Extend address: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, s.GetRequestTimeout())
	defer cancel()
	s.extend, err = extend.Dial(ctx, addr)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Both public entry points use the same cache handle and type binding.
func getExtendCache[K comparable, V any](s *Session, name string, options ...func(*CacheOptions)) (NamedCache[K, V], error) {
	if strings.TrimSpace(name) == "" {
		return nil, errors.New("Extend requires a nonblank cache name")
	}
	var opts CacheOptions
	for _, apply := range options {
		apply(&opts)
	}
	if opts.DefaultExpiry != 0 || opts.NearCacheOptions != nil {
		return nil, fmt.Errorf("%w: Extend cache options", ErrUnsupportedOperation)
	}

	s.mapMutex.Lock()
	defer s.mapMutex.Unlock()
	if s.IsClosed() {
		return nil, ErrClosed
	}
	if existing := s.getNamedCacheClient(name); existing != nil {
		cache, ok := existing.(*NamedCacheClient[K, V])
		if !ok {
			return nil, getExistingError("NamedCache", name)
		}
		return cache, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.GetRequestTimeout())
	defer cancel()
	channel, err := s.extend.Ensure(ctx, name)
	if err != nil {
		return nil, extendError(err)
	}
	bc := newBaseClient[K, V](s, name, s.sessOpts.Format, s.sessOpts, &CacheOptions{})
	bc.extend = channel
	cache := &NamedCacheClient[K, V]{baseClient: bc}
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	if s.IsClosed() {
		return nil, ErrClosed
	}
	s.caches[name] = cache
	return cache, nil
}

func (nc *NamedCacheClient[K, V]) releaseExtend() {
	s := nc.session
	s.mapMutex.Lock()
	s.clientMutex.Lock()
	if s.caches[nc.name] != nc {
		s.clientMutex.Unlock()
		s.mapMutex.Unlock()
		return
	}
	nc.released.Store(true)
	delete(s.caches, nc.name)
	s.clientMutex.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), s.GetRequestTimeout())
	// Release has no error return. Retire a failed channel close so a
	// subsequent acquisition can never share the old channel.
	if err := nc.extend.Release(ctx); err != nil {
		s.extend.Close()
	}
	cancel()
	s.mapMutex.Unlock()
	nc.generateMapLifecycleEvent(nc, Released)
}

func extendError(err error) error {
	switch {
	case errors.Is(err, extend.ErrReleased):
		return ErrReleased
	case errors.Is(err, net.ErrClosed):
		return errors.Join(ErrClosed, err)
	default:
		return err
	}
}
