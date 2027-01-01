/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"
)

func TestNewClientEagerSession(t *testing.T) {
	address, proxy, _ := serveInitProxy(t, "127.0.0.1:0")
	for _, target := range []string{address, "passthrough:///" + address, "dns:///" + address} {
		for _, ready := range []time.Duration{0, 2 * time.Second} {
			for _, format := range []string{"json", "pof"} {
				t.Run(fmt.Sprintf("%s/%s/%s", target, ready, format), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					s, err := coherence.NewSession(ctx, coherence.WithAddress(target), coherence.WithPlainText(),
						coherence.WithFormat(format), coherence.WithReadyTimeout(ready))
					if err != nil {
						t.Fatal(err)
					}
					defer s.Close()
					if s.GetOptions().Address != target || s.GetProtocolVersion() != 1 {
						t.Fatalf("address or negotiated protocol changed: %v", s.GetOptions())
					}
					select {
					case init := <-proxy.received:
						if init.Format != format || init.Protocol != "CacheService" {
							t.Fatal(init)
						}
					default:
						t.Fatal("NewSession returned before its Init")
					}
				})
			}
		}
	}
}

func TestNewClientFailFastAndCanceled(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err = listener.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithReadyTimeout(0))
	if err == nil || s != nil || status.Code(err) != codes.Unavailable || ctx.Err() != nil {
		t.Fatalf("zero-ready session did not fail fast: %v %v", s, err)
	}
	for _, ready := range []time.Duration{0, time.Second} {
		stopped, stop := context.WithCancel(t.Context())
		stop()
		s, err = coherence.NewSession(stopped, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithReadyTimeout(ready))
		if err == nil || s != nil || (!errors.Is(err, context.Canceled) && status.Code(err) != codes.Canceled) {
			t.Fatalf("canceled construction (%s): %v %v", ready, s, err)
		}
	}
}

type newClientTargetObservation struct {
	target    resolver.Target
	authority string
}

// Registered only in isolated child test processes, never in the suite's
// shared resolver registry. All actual transports remain on localhost.
type newClientTestResolver struct {
	scheme, backend, logical string
	seen                     chan newClientTargetObservation
}

func (b *newClientTestResolver) Scheme() string { return b.scheme }
func (b *newClientTestResolver) Build(target resolver.Target, cc resolver.ClientConn, options resolver.BuildOptions) (resolver.Resolver, error) {
	b.seen <- newClientTargetObservation{target, options.Authority}
	address := b.backend
	if b.logical != "" {
		address = target.Endpoint()
		if strings.HasPrefix(address, "newclient440.invalid:") {
			address = b.logical
		}
	}
	err := cc.UpdateState(resolver.State{Addresses: []resolver.Address{{Addr: address}}})
	return newClientTestResolution{}, err
}

type newClientTestResolution struct{}

func (newClientTestResolution) ResolveNow(resolver.ResolveNowOptions) {}
func (newClientTestResolution) Close()                                {}

func newClientSubprocess(t *testing.T, mode string) bool {
	t.Helper()
	const variable = "COHERENCE_NEWCLIENT_TEST_CHILD"
	if os.Getenv(variable) == mode {
		return true
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$", "-test.timeout=15s", "-test.v")
	cmd.Env = append(os.Environ(), variable+"="+mode)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("isolated %s: %v\n%s", mode, err, output)
	}
	t.Logf("isolated %s:\n%s", mode, output)
	return false
}

func TestNewClientRegisteredDefault(t *testing.T) {
	if !newClientSubprocess(t, "default") {
		return
	}
	address, proxy, _ := serveInitProxy(t, "127.0.0.1:0")
	b := &newClientTestResolver{scheme: "newclient440", backend: address, seen: make(chan newClientTargetObservation, 8)}
	resolver.Register(b)
	resolver.SetDefaultScheme(b.scheme)
	for _, tc := range []struct{ address, authority, endpoint, channelAuthority string }{
		{"logical-host:1408", "", "logical-host:1408", "logical-host:1408"},
		{"newclient440://resolver-authority/service%2Fname?query=value", "resolver-authority", "service/name", "service%2Fname"},
		{"unregistered440:///service", "", "unregistered440:///service", "unregistered440:%2F%2F%2Fservice"},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		s, err := coherence.NewSession(ctx, coherence.WithAddress(tc.address), coherence.WithPlainText())
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		s.Close()
		seen := <-b.seen
		if seen.target.URL.Scheme != b.scheme || seen.target.URL.Host != tc.authority || seen.target.Endpoint() != tc.endpoint || seen.authority != tc.channelAuthority {
			t.Fatalf("resolver observation: %+v, want %+v", seen, tc)
		}
		if init := <-proxy.received; init.Format != "json" {
			t.Fatal(init)
		}
		if resolver.GetDefaultScheme() != b.scheme {
			t.Fatal("session changed the application's default scheme")
		}
	}
}

func TestNewClientLocalDNSWithProxy(t *testing.T) {
	if !newClientSubprocess(t, "proxy") {
		return
	}
	backend, proxy, _ := serveInitProxy(t, "127.0.0.1:0")
	_, port, err := net.SplitHostPort(backend)
	if err != nil {
		t.Fatal(err)
	}
	logical := net.JoinHostPort("192.0.2.44", port)
	connects := make(chan string, 8)
	tunnelDone := make(chan struct{}, 8)
	httpProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { tunnelDone <- struct{}{} }()
		connects <- r.Host
		if r.Method != http.MethodConnect || r.Host != logical {
			http.Error(w, "unexpected proxy target", http.StatusBadGateway)
			return
		}
		// The documentation address is only a CONNECT target. This fixture
		// forwards it to the owned localhost server and never dials it.
		upstream, err := net.DialTimeout("tcp", backend, time.Second)
		if err != nil {
			http.Error(w, "local backend unavailable", http.StatusBadGateway)
			return
		}
		defer func() { _ = upstream.Close() }()
		client, buffered, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = client.Close() }()
		if _, err = buffered.WriteString("HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			return
		}
		if err = buffered.Flush(); err != nil {
			return
		}
		readDone := make(chan struct{})
		go func() {
			defer close(readDone)
			_, _ = io.Copy(client, upstream)
			_ = client.Close()
		}()
		_, _ = io.Copy(upstream, buffered)
		_ = upstream.Close()
		<-readDone
	}))
	defer httpProxy.Close()
	for _, variable := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"} {
		t.Setenv(variable, httpProxy.URL)
	}
	for _, variable := range []string{"NO_PROXY", "no_proxy"} {
		t.Setenv(variable, "")
	}
	b := &newClientTestResolver{scheme: "dns", logical: logical, seen: make(chan newClientTargetObservation, 8)}
	resolver.Register(b)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := coherence.NewSession(ctx, coherence.WithAddress("dns:///newclient440.invalid:"+port), coherence.WithPlainText())
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	select {
	case <-tunnelDone:
	case <-ctx.Done():
		t.Fatal("Close did not end the proxy tunnel")
	}
	if target := <-connects; target != logical {
		t.Fatalf("proxy resolved the original hostname: %s", target)
	}
	var resolved bool
	for len(b.seen) > 0 {
		resolved = strings.HasPrefix((<-b.seen).target.Endpoint(), "newclient440.invalid:") || resolved
	}
	if !resolved || len(connects) != 0 || (<-proxy.received).Format != "json" {
		t.Fatal("expected one CONNECT after local target resolution")
	}
}

func TestNewClientTLSAuthorityAndClose(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	seen, ended := make(chan string, 2), make(chan struct{}, 2)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: private}}})),
		grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			defer func() { ended <- struct{}{} }()
			md, _ := metadata.FromIncomingContext(stream.Context())
			seen <- strings.Join(md.Get(":authority"), ",")
			return next(srv, stream)
		}))
	proxy := &initProxy{received: make(chan *pb.InitRequest, 2)}
	pb.RegisterProxyServiceServer(server, proxy)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	construction, stop := context.WithCancel(ctx)
	s, err := coherence.NewSession(construction, coherence.WithAddress(listener.Addr().String()),
		coherence.WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: "localhost"}))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	stop()
	if authority := <-seen; authority != "localhost" {
		t.Fatalf("TLS authority changed: %s", authority)
	}
	if init := <-proxy.received; init.Format != "json" {
		t.Fatal(init)
	}
	s.Close()
	select {
	case <-ended:
	case <-ctx.Done():
		t.Fatal("Close did not end the negotiated stream")
	}
	if !s.IsClosed() {
		t.Fatal("session remained open")
	}
}
