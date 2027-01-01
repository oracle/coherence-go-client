/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"slices"
	"strings"

	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

// Transport selects one wire protocol for the lifetime of a Session.
type Transport string

const (
	// TransportGRPC is the default, with the usual gRPC v1/v0 negotiation.
	TransportGRPC Transport = "grpc"
	// TransportExtend selects the experimental native POF cache profile.
	TransportExtend Transport = "extend"
)

var (
	// ErrUnsupportedOperation indicates that the selected adapter cannot
	// perform the operation or honor a requested option. No fallback occurs.
	ErrUnsupportedOperation = errors.New("unsupported operation for the selected transport")

	// ErrUncertainMutation means an Extend mutation may have reached storage.
	// Reconcile with the server before deciding whether to write again.
	ErrUncertainMutation = extend.ErrUncertain

	// ErrExtendProxyNotFound means the NameService lookup returned no endpoint.
	ErrExtendProxyNotFound = extend.ErrNoService
)

// WithTransport selects a provider once. Omitting it selects [TransportGRPC].
// Extend requires WithFormat("pof"), an explicit address and TLS options
// or [WithPlainText] for numeric loopback. See [WithExtendProxy].
func WithTransport(t Transport) func(*SessionOptions) {
	return func(o *SessionOptions) {
		if o.transport != "" || (t != TransportGRPC && t != TransportExtend) {
			o.invalidTransport = true
			return
		}
		o.transport = t
	}
}

// WithExtendProxy selects the exact Extend proxy service. Use WithScope
// with an unqualified service, or supply "scope:service" here. Required for
// WithAddress("coherence:///host:port/cluster"), optional on direct routes.
func WithExtendProxy(service string) func(*SessionOptions) {
	return func(o *SessionOptions) {
		if service == "" || o.extendProxy != "" {
			o.invalidTransport = true
		}
		o.extendProxy = service
	}
}

type extendIdentity struct{ token []byte }

// WithExtendIdentityToken supplies an already serialized identity for the
// proxy's configured identity asserter. Requires TLS. The bytes are copied
// once and never sent on the temporary NameService connection.
func WithExtendIdentityToken(token []byte) func(*SessionOptions) {
	identity := &extendIdentity{token: bytes.Clone(token)}
	return func(o *SessionOptions) {
		if len(identity.token) == 0 || o.extendIdentity != nil {
			o.invalidTransport = true
		}
		o.extendIdentity = identity
	}
}

func (o *SessionOptions) validateTransport() error {
	if o.invalidTransport {
		return errors.New("invalid or repeated transport, proxy, identity or queue option")
	}
	if o.extendQueues != nil {
		if o.extendQueues.err != nil {
			return o.extendQueues.err
		}
		if o.transport != TransportExtend || !o.POFMessaging {
			return fmt.Errorf("%w: verified queues require Extend POF messaging", ErrUnsupportedOperation)
		}
	}
	if o.transport != TransportExtend {
		if o.extendProxy != "" || o.extendIdentity != nil {
			return fmt.Errorf("%w: Extend options require TransportExtend", ErrUnsupportedOperation)
		}
		return nil
	}
	if o.Format != "pof" {
		return fmt.Errorf("%w: Extend requires WithFormat(\"pof\")", ErrInvalidFormat)
	}
	hasFiles := o.ClientCertPath != "" || o.ClientKeyPath != "" || o.CaCertPath != ""
	hasConfig := o.TlSConfig != nil
	invalidTLS := o.IgnoreInvalidCerts || (hasConfig && o.TlSConfig.InsecureSkipVerify) ||
		(o.ClientCertPath == "") != (o.ClientKeyPath == "")
	if invalidTLS || (o.PlainText && (hasFiles || hasConfig || o.extendIdentity != nil)) ||
		(!o.PlainText && hasFiles == hasConfig) {
		return fmt.Errorf("%w: choose verified Extend TLS configuration, TLS files or explicit loopback plaintext", ErrUnsupportedOperation)
	}
	if o.Scope != "" && (o.extendProxy == "" || strings.Contains(o.extendProxy, ":") || strings.Contains(o.Scope, ":")) {
		return errors.New("use WithScope with an unscoped Extend proxy")
	}
	if o.JSONNumbers || o.interceptors != nil || o.verifiedExpiry != nil ||
		o.ReadyTimeout != 0 || o.DisconnectTimeout != 0 {
		return fmt.Errorf("%w: incompatible Extend session options", ErrUnsupportedOperation)
	}
	if o.Address == "" {
		return errors.New("Extend requires an explicit address and port")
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
// On Extend, version 11 supports the cache IsReady request. Its result can change.
type SessionCapabilities struct {
	Transport           Transport
	CacheServiceVersion int32
	MessagingVersion    int32
	NamedCacheVersion   int32
	TopicServiceVersion int32  // Extend only, while a Topics channel is open
	NamedTopicVersion   int32  // Extend only, independent of CacheService
	ExtendGeneration    uint64 // increases after each successful replacement
	ExtendEndpoint      string // connected route, independent of the TLS server name
	SingleEntry         bool   // Get, Lookup, GetOrDefault, ContainsKey, Put and Remove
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
			p := s.extend.Profile()
			c.ExtendGeneration, c.ExtendEndpoint = p.Generation, p.Endpoint
			c.MessagingVersion, c.CacheServiceVersion, c.NamedCacheVersion = p.Messaging, p.Service, p.NamedCache
			if s.extend.HasTopicChannels() {
				c.MessagingVersion, c.TopicServiceVersion, c.NamedTopicVersion = 3, 1, 1
			}
			c.SingleEntry = p.Generation != 0
			if c.SingleEntry {
				c.MapListeners, c.NearCache, c.Destroy = true, true, true
				c.Bulk, c.SinglePutExpiry = true, true
				c.Queries, c.EntryProcessors, c.Aggregations = true, true, true
			}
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

func (o *SessionOptions) extendConfig() (extend.Config, error) {
	cfg := extend.Config{Address: o.Address, Proxy: o.extendProxy}
	if o.Scope != "" {
		cfg.Proxy = o.Scope + ":" + cfg.Proxy
	}
	if rest, ok := strings.CutPrefix(o.Address, "coherence:///"); ok {
		cfg.Address, cfg.Cluster, _ = strings.Cut(rest, "/")
		if cfg.Cluster == "" {
			return cfg, errors.New("Extend discovery requires an explicit cluster")
		}
	}
	for _, name := range []string{o.Scope, cfg.Cluster, o.extendProxy} {
		if strings.TrimSpace(name) != name || strings.ContainsAny(name, "/?#\x00") || strings.HasPrefix(name, ":") || strings.HasSuffix(name, ":") || strings.Count(name, ":") > 1 {
			return cfg, errors.New("invalid Extend cluster, scope or proxy name")
		}
	}
	if o.extendIdentity != nil {
		cfg.Identity = o.extendIdentity.token
	}
	if o.PlainText {
		return cfg, nil
	}
	t := &tls.Config{}
	if o.TlSConfig != nil {
		t = o.TlSConfig.Clone()
		if t.RootCAs != nil {
			t.RootCAs = t.RootCAs.Clone()
		}
		// Clone copies slice headers. Keep the selected certificate chains
		// and negotiation settings stable across reconnects. Private keys
		// and callbacks remain application-owned, as in crypto/tls.
		t.Certificates = slices.Clone(t.Certificates)
		for i := range t.Certificates {
			cert := &t.Certificates[i]
			cert.Certificate = slices.Clone(cert.Certificate)
			for j, der := range cert.Certificate {
				cert.Certificate[j] = bytes.Clone(der)
			}
		}
		t.NextProtos = slices.Clone(t.NextProtos)
		t.CipherSuites = slices.Clone(t.CipherSuites)
		t.CurvePreferences = slices.Clone(t.CurvePreferences)
	} else {
		if o.CaCertPath != "" {
			pem, err := os.ReadFile(o.CaCertPath)
			if err != nil {
				return cfg, err
			}
			t.RootCAs = x509.NewCertPool()
			if !t.RootCAs.AppendCertsFromPEM(pem) {
				return cfg, errors.New("no certificates in Extend trust file")
			}
		}
		if o.ClientCertPath != "" {
			cert, err := tls.LoadX509KeyPair(o.ClientCertPath, o.ClientKeyPath)
			if err != nil {
				return cfg, err
			}
			t.Certificates = []tls.Certificate{cert}
		}
	}
	// Resolve the authority exactly once, before discovery or redirection.
	if t.ServerName == "" {
		host, _, err := net.SplitHostPort(cfg.Address)
		if err != nil {
			return cfg, err
		}
		t.ServerName = host
	}
	cfg.TLS = t
	return cfg, nil
}

func (s *Session) openExtend(ctx context.Context) (*Session, error) {
	cfg, err := s.sessOpts.extendConfig()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.GetRequestTimeout())
	defer cancel()
	if s.sessOpts.POFMessaging {
		s.extend, err = extend.OpenMessaging(ctx, cfg)
	} else {
		s.extend, err = extend.Open(ctx, cfg)
	}
	if err != nil {
		return nil, err
	}
	return s, nil
}

// KeyAssociation supplies a routing key for Extend. Implement this on a
// fixed-schema POF key using a value receiver. Return nil for ordinary routing.
// The association must be deterministic and agree with the storage members.
type KeyAssociation interface{ GetAssociatedKey() any }

// Both public entry points use the same cache handle and type binding.
func getExtendCache[K comparable, V any](s *Session, name string, allowExpiry bool, options ...func(*CacheOptions)) (NamedCache[K, V], error) {
	if _, reserved := s.sessOpts.extendQueue(name); reserved {
		return nil, fmt.Errorf("%w: cache %q is reserved for an Extend queue", ErrUnsupportedOperation, name)
	}
	if strings.TrimSpace(name) == "" {
		return nil, errors.New("Extend requires a nonblank cache name")
	}
	s.mapMutex.Lock()
	defer s.mapMutex.Unlock()
	if s.IsClosed() {
		return nil, ErrClosed
	}
	existing := s.getNamedCacheClient(name)
	cache, ok := existing.(*NamedCacheClient[K, V])
	var opts CacheOptions
	if ok {
		opts.DefaultExpiry = cache.cacheOpts.DefaultExpiry
	}
	for _, apply := range options {
		apply(&opts)
	}
	if !allowExpiry && opts.DefaultExpiry != 0 {
		return nil, errors.New("you cannot use a non-zero expiry for a NamedMap")
	}
	if err := checkCacheExpiry(singlePutExpiry(opts.DefaultExpiry)); err != nil {
		return nil, err
	}
	if err := opts.configureNearCache(); err != nil {
		return nil, err
	}

	if existing != nil {
		if !ok {
			return nil, getExistingError("NamedCache", name)
		}
		if !isNearCacheEqual[K, V](cache.nearCache, opts.NearCacheOptions) {
			return nil, getExistingNearCacheError("NamedCache", name)
		}
		if singlePutExpiry(cache.cacheOpts.DefaultExpiry) != singlePutExpiry(opts.DefaultExpiry) {
			return nil, fmt.Errorf("NamedCache %q already has default expiry %s, requested %s", name, cache.cacheOpts.DefaultExpiry, opts.DefaultExpiry)
		}
		return cache, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.GetRequestTimeout())
	defer cancel()
	channel, err := s.extend.Ensure(ctx, name)
	if err != nil {
		return nil, extendError(err)
	}
	bc := newBaseClient[K, V](s, name, s.sessOpts.Format, s.sessOpts, &opts)
	bc.extend = channel
	if reflect.TypeFor[K]().Kind() == reflect.Interface || reflect.TypeFor[K]().Implements(reflect.TypeFor[KeyAssociation]()) {
		channel.AssociatedKey = func(frame []byte) ([]byte, error) {
			key, e := bc.keySerializer.Deserialize(frame)
			if e != nil {
				return nil, e
			}
			if provider, ok := any(*key).(KeyAssociation); ok {
				if associated := provider.GetAssociatedKey(); associated != nil {
					return pof.NewKeySerializer[any](s.pofCodec).Serialize(associated)
				}
			}
			return nil, nil
		}
	}
	cache = &NamedCacheClient[K, V]{baseClient: bc}
	bc.extendSource = cache
	if bc.nearCache != nil {
		if err = bc.ensureWatch(ctx); err == nil {
			err = cache.subscribeNearCache()
		}
		if err != nil {
			bc.listeners.set.recovery.stop()
			channel.Release(ctx)
			return nil, err
		}
	}
	s.clientMutex.Lock()
	defer s.clientMutex.Unlock()
	if s.IsClosed() {
		return nil, ErrClosed
	}
	if bc.destroyed.Load() {
		return nil, ErrDestroyed
	}
	s.caches[name] = cache
	return cache, nil
}

func (nc *NamedCacheClient[K, V]) releaseExtend() {
	s := nc.session
	nc.listeners.set.recovery.interrupt()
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
	nc.listeners.set.recovery.stop()
	nc.listenerGap()
	ctx, cancel := context.WithTimeout(context.Background(), s.GetRequestTimeout())
	nc.extend.Release(ctx)
	cancel()
	s.mapMutex.Unlock()
	nc.generateMapLifecycleEvent(nc, Released)
}

func extendError(err error) error {
	switch {
	case errors.Is(err, extend.ErrReadyUnsupported):
		return errors.Join(ErrUnsupportedOperation, err)
	case errors.Is(err, extend.ErrReleased):
		return ErrReleased
	case errors.Is(err, net.ErrClosed):
		return errors.Join(ErrClosed, err)
	default:
		return err
	}
}
