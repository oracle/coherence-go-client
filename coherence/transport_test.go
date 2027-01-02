/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func TestSessionTransportGRPC(t *testing.T) {
	for _, test := range []struct {
		name    string
		version int
		options []func(*SessionOptions)
	}{
		{"implicit v0", 0, nil}, {"explicit v0", 0, []func(*SessionOptions){WithTransport(TransportGRPC)}},
		{"implicit v1", 1, nil}, {"explicit v1", 1, []func(*SessionOptions){WithTransport(TransportGRPC)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			address, _, _ := startInterceptorPeer(t, "127.0.0.1:0", test.version, 15)
			s := interceptorSession(t, ctx, address, &interceptorTrace{}, test.options...)
			caps := s.Capabilities()
			if s.GetTransport() != TransportGRPC || s.extend != nil || s.GetOptions().Format != "json" || caps.Transport != TransportGRPC ||
				int(caps.CacheServiceVersion) != test.version || !caps.SingleEntry || !caps.MapListeners || caps.NamedCacheVersion != 0 {
				t.Fatalf("unexpected gRPC selection: %+v", caps)
			}
			m, err := GetNamedMap[string, string](s, "one")
			if err != nil {
				t.Fatal(err)
			}
			stream := m.InvokeAll(ctx, []string{"k"}, nil)
			if row, ok := <-stream; !ok || !errors.Is(row.Err, ErrUnsupportedOperation) {
				t.Fatal("expected unsupported legacy InvokeAll")
			}
			if _, ok := <-stream; ok {
				t.Fatal("expected a single error")
			}
			if size, e := m.Size(ctx); e != nil || size != 7 {
				t.Fatalf("gRPC Size: %d %v", size, e)
			}
			s.Close()
			if s.Capabilities() != (SessionCapabilities{Transport: TransportGRPC}) {
				t.Fatal("closed session still advertises operations")
			}
		})
	}
}

func TestSessionTransportOptions(t *testing.T) {
	ctx := t.Context()
	for _, values := range [][]Transport{{""}, {"unknown"}, {TransportGRPC, TransportGRPC}, {TransportExtend, TransportExtend}, {TransportExtend, TransportGRPC}, {TransportGRPC, TransportExtend}} {
		var opts []func(*SessionOptions)
		for _, v := range values {
			opts = append(opts, WithTransport(v))
		}
		if _, err := configuredSession(ctx, opts...); err == nil {
			t.Fatalf("accepted %q", values)
		}
	}
	t.Setenv(envHostName, "127.0.0.1:1408")
	t.Setenv(envReadyTimeout, "not an Extend option")
	t.Setenv(envDisconnectTimeout, "not an Extend option")
	base := []func(*SessionOptions){WithTransport(TransportExtend), WithPlainText(), WithFormat("pof"), WithAddress("127.0.0.1:7777"), WithRequestTimeout(time.Second)}
	messaging, err := configuredSession(ctx, append(base, WithPOFMessaging())...)
	if err != nil || !messaging.sessOpts.POFMessaging || messaging.Capabilities().NamedTopicVersion != 0 {
		t.Fatalf("POF opt-in must not imply a negotiated topic connection: %v", err)
	}
	for name, opt := range map[string]func(*SessionOptions){
		"implicit address": WithAddress(""), "implicit TLS": func(o *SessionOptions) { o.PlainText = false },
		"format": WithFormat("json"), "number": WithJSONNumbers(), "scope": WithScope("other"),
		"guarded cache": WithGuardedCacheOperations(), "expiry": WithVerifiedV1Expiry(), "ready": WithReadyTimeout(time.Second),
		"disconnect": WithDisconnectTimeout(time.Second), "request": WithRequestTimeout(-1),
		"tls": WithTLSConfig(&tls.Config{}), "cert": WithTLSClientCert("cert"), "key": WithTLSClientKey("key"),
		"CA": WithTLSCertsPath("CA"), "ignore": WithIgnoreInvalidCerts(),
		"unary":  WithUnaryInterceptors(new(interceptorTrace).unary("a")),
		"stream": WithStreamInterceptors(new(interceptorTrace).stream("a")),
	} {
		if _, err := configuredSession(ctx, append(base, opt)...); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
	for _, host := range []string{"localhost:1408", "coherence:///127.0.0.1:7574", "192.0.2.1:1", "127.0.0.1:0"} {
		if s, err := NewSession(ctx, append(base, WithAddress(host))...); err == nil || s != nil {
			t.Fatalf("accepted %q", host)
		}
	}
	var retained *SessionOptions
	s, err := configuredSession(ctx, append(base, func(o *SessionOptions) { retained = o })...)
	if err != nil {
		t.Fatal(err)
	}
	opts := *s.GetOptions()
	*retained = SessionOptions{}
	copy := s.GetOptions()
	*copy = SessionOptions{}
	if !map[SessionOptions]bool{opts: true}[*s.GetOptions()] || s.GetTransport() != TransportExtend ||
		s.GetRequestTimeout() != time.Second || s.GetReadyTimeout() != 0 || s.GetDisconnectTimeout() != 0 || s.GetOptions().Address != "127.0.0.1:7777" {
		t.Fatal("mutable option inputs changed the session")
	}
	if err = s.ensureConnection(); !errors.Is(err, ErrUnsupportedOperation) || s.conn != nil {
		t.Fatalf("unexpected gRPC connection: %v", err)
	}
}

func TestTransportExtendHandshakeFailure(t *testing.T) {
	// An explicit provider failure must not dial the default gRPC endpoint.
	address, _, peer := startInterceptorPeer(t, "127.0.0.1:0", 1, 12)
	t.Setenv(envHostName, address)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	done := make(chan error, 1)
	go func() {
		c, e := l.Accept()
		if e == nil {
			defer func() { _ = c.Close() }()
			_ = c.SetDeadline(time.Now().Add(3 * time.Second))
			var b [1]byte
			_, e = c.Read(b[:])
			if e == nil {
				_, e = c.Write([]byte{1, 0})
			}
		}
		done <- e
	}()
	session, err := NewSession(ctx, WithFormat("pof"), WithPlainText(), WithTransport(TransportExtend), WithAddress(l.Addr().String()))
	if session != nil || err == nil || errors.Is(err, ErrUncertainMutation) {
		t.Fatalf("bad handshake: %v", err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-peer.observations:
		t.Fatalf("unexpected fallback: %+v", got)
	default:
	}
}

func TestExtendConnectionPolicy(t *testing.T) {
	ctx := t.Context()
	for _, opt := range []func(*SessionOptions){WithExtendIdentityToken([]byte("x")), WithExtendProxy("svc")} {
		if _, e := configuredSession(ctx, opt); e == nil {
			t.Fatal("gRPC accepted an Extend option")
		}
	}
	base := []func(*SessionOptions){WithTransport(TransportExtend), WithFormat("pof"), WithAddress("coherence:///server.test:7574/cluster"), WithExtendProxy("Proxy"), WithScope("tenant")}
	for _, opt := range [][]func(*SessionOptions){
		{WithPlainText(), WithExtendIdentityToken([]byte("x"))},
		{WithTLSConfig(&tls.Config{InsecureSkipVerify: true})},
		{WithTLSClientKey("key")},
		{WithTLSConfig(&tls.Config{}), WithTLSCertsPath("ca")},
		{WithPlainText(), WithExtendProxy("another")},
		{WithTLSConfig(&tls.Config{}), WithExtendIdentityToken(nil)},
		{WithTLSConfig(&tls.Config{}), WithExtendIdentityToken([]byte("x")), WithExtendIdentityToken([]byte("y"))},
		{WithPlainText(), WithScope("a:b")},
	} {
		if _, e := configuredSession(ctx, append(base, opt...)...); e == nil {
			t.Fatal("invalid Extend option set")
		}
	}
	token := []byte("original")
	opt := WithExtendIdentityToken(token)
	token[0] = 'x'
	s, err := configuredSession(ctx, append(base, WithTLSConfig(&tls.Config{}), opt)...)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := s.GetOptions().extendConfig()
	if err != nil || cfg.Address != "server.test:7574" || cfg.Cluster != "cluster" || cfg.Proxy != "tenant:Proxy" || cfg.TLS.ServerName != "server.test" || string(cfg.Identity) != "original" {
		t.Fatalf("wrong Extend settings: %v", err)
	}
	for _, addr := range []string{"coherence:///server:7574", "coherence:///server:7574/", "coherence:///server:7574/cluster/path"} {
		o := s.GetOptions()
		o.Address = addr
		if _, err = o.extendConfig(); err == nil {
			t.Fatalf("accepted %q", addr)
		}
	}
}

func TestTransportExtendUnsupported(t *testing.T) {
	ctx := t.Context()
	s, err := configuredSession(ctx, WithTransport(TransportExtend), WithPlainText(), WithFormat("pof"), WithAddress("127.0.0.1:7777"))
	if err != nil {
		t.Fatal(err)
	}
	if c, e := GetNamedCache[string, int32](s, "test", WithNearCache(&NearCacheOptions{HighUnits: -1})); c != nil || e == nil {
		t.Fatal("accepted invalid near options")
	}
	if m, e := GetNamedMap[string, int32](s, "  "); m != nil || e == nil {
		t.Fatal("blank name accepted")
	}
	if m, e := GetNamedMap[string, int32](s, "test", WithExpiry(time.Second)); m != nil || e == nil {
		t.Fatal("accepted default expiry on map")
	}
	if _, err = s.GetCacheServiceInfo(); !errors.Is(err, ErrUnsupportedOperation) {
		t.Fatal("reported gRPC v0 expiry support")
	}
	if _, err = GetNamedTopic[string](ctx, s, "topic"); !errors.Is(err, ErrUnsupportedOperation) {
		t.Fatalf("topic: %v", err)
	}
	if _, err = GetNamedDeQueue[string](ctx, s, "queue"); !errors.Is(err, ErrUnsupportedOperation) {
		t.Fatalf("queue: %v", err)
	}
	if err = CreateSubscriberGroup(ctx, s, "topic", "group"); !errors.Is(err, ErrUnsupportedOperation) {
		t.Fatalf("group: %v", err)
	}
	if s.conn != nil {
		t.Fatal("unsupported operations opened gRPC")
	}
}

func TestTransportExtendRegistrySnapshot(t *testing.T) {
	type late struct{ N int32 }
	var registry pof.Registry
	s, err := configuredSession(t.Context(), WithTransport(TransportExtend), WithPlainText(), WithFormat("pof"), WithPOFRegistry(&registry), WithAddress("127.0.0.1:7777"))
	if err != nil {
		t.Fatal(err)
	}
	if err = pof.Register(&registry, 10999, 0, func(w *pof.Writer, v late) { w.Write(0, v.N) }, func(r *pof.Reader) late { return late{pof.Read[int32](r, 0)} }); err != nil {
		t.Fatal(err)
	}
	if _, err = sessionSerializer[late](s).Serialize(late{1}); err == nil {
		t.Fatal("late value registration affected the session")
	}
	if _, err = sessionKeySerializer[late](s).Serialize(late{1}); err == nil {
		t.Fatal("late key registration affected the session")
	}
	if _, err = pof.NewKeySerializer[late](pof.NewCodec(&registry)).Serialize(late{1}); err != nil {
		t.Fatal(err)
	}
}
