/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
)

func prepareTLS(t *testing.T, ctx context.Context, dir, jar string) *tls.Config {
	t.Helper()
	run := func(program string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, program, args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v\n%s", program, err, out)
		}
	}
	src, err := filepath.Abs("testdata/Routing.java")
	check(t, err)
	run("javac", "-proc:none", "-cp", jar, "-d", dir, src)
	run("keytool", "-genkeypair", "-alias", "server", "-keyalg", "EC", "-dname", "CN=extend.test", "-ext", "SAN=dns:extend.test,dns:localhost", "-storetype", "PKCS12", "-keystore", "server.p12", "-storepass", "test-only")
	run("keytool", "-exportcert", "-alias", "server", "-keystore", "server.p12", "-storepass", "test-only", "-rfc", "-file", "server.pem")
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(t, err)
	client := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "127.0.0.1"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, KeyUsage: x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, client, client, &priv.PublicKey, priv)
	check(t, err)
	key, err := x509.MarshalPKCS8PrivateKey(priv)
	check(t, err)
	check(t, os.WriteFile(filepath.Join(dir, "client.key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600))
	check(t, os.WriteFile(filepath.Join(dir, "client.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600))
	run("keytool", "-importcert", "-noprompt", "-alias", "go", "-keystore", "trust.p12", "-storetype", "PKCS12", "-storepass", "test-only", "-file", "client.pem")
	roots := x509.NewCertPool()
	trust, err := os.ReadFile(filepath.Join(dir, "server.pem"))
	check(t, err)
	if !roots.AppendCertsFromPEM(trust) {
		t.Fatal("empty test trust")
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv}
	return &tls.Config{RootCAs: roots, ServerName: "extend.test", Certificates: []tls.Certificate{cert}}
}

func startRoute(t *testing.T, ctx context.Context, dir, jar, cluster string, ns, proxy, memberPort int, storage bool) func(string) {
	t.Helper()
	fixtures, err := filepath.Abs("testdata")
	check(t, err)
	sep := string(os.PathListSeparator)
	cmd := exec.CommandContext(ctx, "java", "-Xmx256m", "-Djava.net.preferIPv4Stack=true",
		"-Dcoherence.localhost=127.0.0.1", "-Dcoherence.wka=127.0.0.1",
		"-Dcoherence.cluster="+cluster, "-Dcoherence.clusterport="+strconv.Itoa(ns),
		"-Dcoherence.localport="+strconv.Itoa(memberPort),
		"-Dcoherence.cacheconfig=routing.xml", "-Dcoherence.serializer=pof",
		"-Dcoherence.distributed.localstorage="+strconv.FormatBool(storage),
		"-Dproof.port="+strconv.Itoa(proxy), "-cp", dir+sep+fixtures+sep+jar, "sample.Routing")
	cmd.Dir = dir
	return startTestMember(t, cmd, proxy, memberPort, storage)
}

func startTestMember(t *testing.T, cmd *exec.Cmd, proxy, memberPort int, storage bool) func(string) {
	t.Helper()
	var log bytes.Buffer
	cmd.Stderr = &log
	in, err := cmd.StdinPipe()
	check(t, err)
	out, err := cmd.StdoutPipe()
	check(t, err)
	check(t, cmd.Start())
	stopped := false
	stop := func() {
		t.Helper()
		if !stopped {
			stopped = true
			_ = in.Close()
			if err := cmd.Wait(); err != nil {
				t.Errorf("Java proxy %d: %v", proxy, err)
			}
			t.Logf("proxy %d member port %d pid %d exit %d", proxy, memberPort, cmd.Process.Pid, cmd.ProcessState.ExitCode())
		}
	}
	t.Cleanup(func() {
		stop()
		if t.Failed() {
			t.Log(log.String())
		}
	})
	scanner := bufio.NewScanner(out)
	expect := func(want string) {
		t.Helper()
		if !scanner.Scan() || scanner.Text() != want {
			t.Fatalf("expected %s got %q (%v)", want, scanner.Text(), scanner.Err())
		}
	}
	expect("READY")
	return func(command string) {
		t.Helper()
		if command == "abrupt" {
			// Only the dedicated non-storage proxy owned by this test.
			if storage || stopped {
				t.Fatal("invalid proxy loss target")
			}
			check(t, cmd.Process.Kill())
			stopped = true
			_ = in.Close()
			if err := cmd.Wait(); err == nil || cmd.ProcessState == nil || cmd.ProcessState.Success() {
				t.Fatal("expected abrupt proxy exit")
			}
			t.Logf("abrupt proxy loss %d pid %d: %v", proxy, cmd.Process.Pid, cmd.ProcessState)
			return
		}
		if command == "stop" {
			stop()
			return
		}
		_, err := io.WriteString(in, command+"\n")
		check(t, err)
		expect("OK")
	}
}

func TestJavaConnectivity(t *testing.T) {
	jar := os.Getenv("EXTEND_COHERENCE_JAR")
	if jar == "" {
		t.Skip("set EXTEND_COHERENCE_JAR to the stock CE core JAR")
	}
	jar, err := filepath.Abs(jar)
	check(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
	t.Cleanup(cancel)
	dir := t.TempDir()
	cfg := prepareTLS(t, ctx, dir, jar)
	ns := port(t, 0)
	a := port(t, ns)
	cluster := fmt.Sprintf("go-routes-%d-%d", os.Getpid(), ns)
	address := func(p int) string { return "127.0.0.1:" + strconv.Itoa(p) }
	discovery := "coherence:///" + address(ns) + "/" + cluster
	first := startRoute(t, ctx, dir, jar, cluster, ns, a, 0, true)
	dial := func(addr, name string, config *tls.Config) (*coherence.Session, error) {
		return coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithFormat("pof"),
			coherence.WithAddress(addr), coherence.WithScope("tenant"), coherence.WithExtendProxy(name), coherence.WithTLSConfig(config), coherence.WithRequestTimeout(10*time.Second))
	}
	open := func(addr string) *coherence.Session {
		t.Helper()
		s, e := dial(addr, "SecureProxy", cfg)
		check(t, e)
		t.Cleanup(s.Close)
		return s
	}
	assertRoute := func(s *coherence.Session, endpoint int, generation uint64) {
		t.Helper()
		got := s.Capabilities()
		if got.ExtendGeneration != generation || got.ExtendEndpoint != address(endpoint) || !got.SingleEntry || got.MessagingVersion != 3 || got.NamedCacheVersion != 13 || got.CacheServiceVersion != 2 {
			t.Fatalf("wrong route: %+v", got)
		}
		t.Logf("selected proxy %s generation %d", got.ExtendEndpoint, got.ExtendGeneration)
	}
	direct := open(address(a))
	assertRoute(direct, a, 1)
	files, e := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithFormat("pof"),
		coherence.WithAddress("localhost:"+strconv.Itoa(a)), coherence.WithTLSCertsPath(filepath.Join(dir, "server.pem")),
		coherence.WithTLSClientCert(filepath.Join(dir, "client.pem")), coherence.WithTLSClientKey(filepath.Join(dir, "client.key")))
	check(t, e)
	t.Cleanup(files.Close)
	assertRoute(files, a, 1)
	s := open(discovery)
	assertRoute(s, a, 1)
	cache, err := coherence.GetNamedCache[string, int32](s, "routes")
	check(t, err)
	_, err = cache.Put(ctx, "key", 42)
	check(t, err)
	first("verify")
	if bad, e := dial(discovery, "Missing", cfg); bad != nil || !errors.Is(e, coherence.ErrExtendProxyNotFound) {
		t.Fatalf("missing proxy: %v", e)
	}
	for _, tc := range []string{"name", "trust", "client", "cluster"} {
		bad := cfg.Clone()
		addr := address(a)
		switch tc {
		case "name":
			bad.ServerName = "wrong.test"
		case "trust":
			bad.RootCAs = x509.NewCertPool()
		case "client":
			bad.Certificates = nil
		case "cluster":
			addr = discovery + "-wrong"
		}
		if session, e := dial(addr, "SecureProxy", bad); session != nil || e == nil {
			t.Fatalf("accepted invalid %s", tc)
		}
	}
	// Stock hardened CE refuses even a serialized Java Subject. An identity
	// refusal must never be retried anonymously.
	token, err := os.ReadFile(filepath.Join(dir, "subject.pof"))
	check(t, err)
	if bad, e := coherence.NewSession(ctx, coherence.WithTransport(coherence.TransportExtend), coherence.WithFormat("pof"),
		coherence.WithAddress(discovery), coherence.WithExtendProxy("tenant:SecureProxy"), coherence.WithTLSConfig(cfg),
		coherence.WithExtendIdentityToken(token)); bad != nil || e == nil {
		t.Fatalf("accepted untrusted Subject: %v", e)
	}
	lostConfirmation(t, ctx, address(a), open, cache)

	// A proxy port of -1 asks CE to allocate a subport on the member's
	// TCP port. Both routes must send that subport before starting mTLS.
	var base int
	for range 10 {
		if p := port(t, ns); p >= 32768 && p < 65535 {
			base = p
			break
		}
	}
	if base == 0 {
		t.Fatal("no high TCP port available for a positive multiplexed address")
	}
	shared := startRoute(t, ctx, dir, jar, cluster, ns, -1, base, false)
	first("2")
	shared("2")
	redirected := open(address(a))
	lookedUp := open(discovery)
	got := redirected.Capabilities().ExtendEndpoint
	suffix, matched := strings.CutPrefix(got, address(base)+"/")
	sub, e := strconv.ParseUint(suffix, 10, 16)
	if !matched || e != nil || sub == 0 || got != lookedUp.Capabilities().ExtendEndpoint {
		t.Fatalf("expected shared port %d, redirect %q, lookup %q", base, got, lookedUp.Capabilities().ExtendEndpoint)
	}
	read := func(routes coherence.NamedCache[string, int32]) {
		t.Helper()
		value, found, err := routes.Lookup(ctx, "key")
		check(t, err)
		if !found || value == nil || *value != 42 {
			t.Fatal("storage value missing")
		}
	}
	for _, session := range []*coherence.Session{redirected, lookedUp} {
		routes, err := coherence.GetNamedCache[string, int32](session, "routes")
		check(t, err)
		read(routes)
	}
	t.Logf("redirect and NameService selected multiplexed proxy %s", got)
	redirected.Close()
	lookedUp.Close()
	shared("stop")
	first("1")

	for _, mode := range []string{"stop", "abrupt"} {
		b := port(t, ns)
		second := startRoute(t, ctx, dir, jar, cluster, ns, b, 0, false)
		first("2")
		second("2")
		via := open(address(a))
		assertRoute(via, b, 1)
		discovered := open(discovery)
		assertRoute(discovered, b, 1)
		retained, err := coherence.GetNamedCache[string, int32](discovered, "routes")
		check(t, err)
		read(retained)
		pager, err := coherence.NewKeyPager(retained, nil, 1)
		check(t, err)
		if rows, e := pager.Next(ctx); e != nil || len(rows) != 1 {
			t.Fatalf("initial page: %v %v", rows, e)
		}
		afterLoss := observeRecovery(t, ctx, discovered, s)
		transitions := make(chan coherence.SessionLifecycleEventType, 4)
		discovered.AddSessionLifecycleListener(coherence.NewSessionLifecycleListener().OnAny(func(e coherence.SessionLifecycleEvent) { transitions <- e.Type() }))
		expect := func(kind coherence.SessionLifecycleEventType) {
			t.Helper()
			select {
			case event := <-transitions:
				if event != kind {
					t.Fatalf("expected %s got %s", kind, event)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("missing %s", kind)
			}
		}
		if mode == "abrupt" {
			cfg.ServerName = "mutated.invalid"
			cfg.Certificates[0].Certificate[0][0] ^= 1
		}
		second(mode)
		first("1")
		if _, _, e := retained.Lookup(ctx, "key"); e == nil || errors.Is(e, coherence.ErrUncertainMutation) || discovered.IsClosed() || discovered.Capabilities().SingleEntry {
			t.Fatalf("connection loss: %v", e)
		}
		expect(coherence.Disconnected)
		read(retained)
		expect(coherence.Reconnected)
		assertRoute(discovered, a, 2)
		if rows, e := pager.Next(ctx); e == nil || rows != nil {
			t.Fatalf("page migrated after %s: %v %v", mode, rows, e)
		}
		if rows, e := pager.Page(ctx, 0); e != nil || len(rows) != 1 {
			t.Fatalf("page restart after %s: %v %v", mode, rows, e)
		}
		afterLoss()
		assertRoute(s, a, 1)
		read(cache)
		first("verify")
		via.Close()
		discovered.Close()
		t.Logf("recovered after %s on a changed endpoint", mode)
	}
}

// A one-connection relay forwards opaque TLS records and holds the response
// after cache acquisition. An independent session observes storage first.
func lostConfirmation(t *testing.T, ctx context.Context, target string, open func(string) *coherence.Session, observer coherence.NamedCache[string, int32]) {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	defer func() { _ = l.Close() }()
	hold, held, done, release := holdReply(ctx, l, target)
	defer release()
	s := open(l.Addr().String())
	defer s.Close()
	cache, err := coherence.GetNamedCache[string, int32](s, "routes")
	check(t, err)
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, e := cache.Put(canceled, "not-sent", 7); !errors.Is(e, context.Canceled) || errors.Is(e, coherence.ErrUncertainMutation) {
		t.Fatalf("predispatch cancellation: %v", e)
	}
	hold.Store(true)
	pending, cancel := context.WithCancelCause(ctx)
	cause := errors.New("cancel after independent readback")
	defer cancel(nil)
	result := make(chan error, 1)
	go func() { _, e := cache.Put(pending, "uncertain", 23); result <- e }()
	select {
	case <-held:
	case e := <-done:
		t.Fatalf("response relay: %v", e)
	case e := <-result:
		t.Fatalf("premature completion: %v", e)
	case <-time.After(12 * time.Second):
		t.Fatal("timeout awaiting held reply")
	}
	value, ok, err := observer.Lookup(ctx, "uncertain")
	check(t, err)
	if !ok || value == nil || *value != 23 {
		t.Fatal("unconfirmed write not visible to independent observer")
	}
	cancel(cause)
	select {
	case e := <-result:
		if !errors.Is(e, coherence.ErrUncertainMutation) || !errors.Is(e, cause) || !errors.Is(e, context.Canceled) {
			t.Fatalf("lost confirmation: %v", e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancellation did not interrupt TLS read")
	}
	select {
	case e := <-done:
		check(t, e)
	case <-time.After(3 * time.Second):
		t.Fatal("relay did not see connection retirement")
	}
	if _, present, e := observer.Lookup(ctx, "not-sent"); e != nil || present {
		t.Fatalf("pre-canceled write appeared: %v", e)
	}
	t.Log("TLS relay verified pre-cancel, applied write, lost confirmation and connection retirement")
}

// Forward opaque bytes until the caller selects a reply to withhold.
func holdReply(ctx context.Context, l net.Listener, target string) (*atomic.Bool, <-chan struct{}, <-chan error, func()) {
	var hold atomic.Bool
	held := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		down, e := l.Accept()
		if e != nil {
			done <- e
			return
		}
		defer func() { _ = down.Close() }()
		up, e := new(net.Dialer).DialContext(ctx, "tcp", target)
		if e != nil {
			done <- e
			return
		}
		defer func() { _ = up.Close() }()
		end := time.Now().Add(20 * time.Second)
		_ = down.SetDeadline(end)
		_ = up.SetDeadline(end)
		sent := make(chan struct{})
		go func() { _, _ = io.Copy(up, down); close(sent) }()
		buf := make([]byte, 32768)
		for {
			n, e := up.Read(buf)
			if e != nil {
				done <- e
				return
			}
			if hold.Load() {
				close(held)
				select {
				case <-release:
					return
				case <-sent:
				}
				// Delivery after cancellation cannot confirm this or any later operation.
				_, _ = down.Write(buf[:n])
				done <- nil
				return
			}
			if _, e = down.Write(buf[:n]); e != nil {
				done <- e
				return
			}
		}
	}()
	return &hold, held, done, func() { close(release) }
}
