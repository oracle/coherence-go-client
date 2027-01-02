/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strconv"
	"testing"
	"time"
)

// Assemble the stock CE 26.10 OpenConnection redirection envelope with a
// shortened trace. None of the strings should influence address selection.
func redirectReply(t *testing.T, ports ...int) message {
	t.Helper()
	m := request(0, 0, 4, 1)
	m.ints(1, pofTrue, 3, 3, 0)
	check(t, m.field(0, "com.tangosol.net.messaging.ConnectionException"))
	check(t, m.field(1, "connection redirected"))
	m.ints(2, -23, pofString, 1, 3)
	m = append(m, "abc"...)
	m.ints(3, pofNull, -1, 10, pofTrue, 11, -22, int64(len(ports)))
	for _, port := range ports {
		m.ints(pofArray, 2)
		m.ints(pofString, 9)
		m = append(m, "127.0.0.1"...)
		m.ints(pofInt32, int64(port))
	}
	return m
}

func TestRedirectProtocol(t *testing.T) {
	raw := append(redirectReply(t, 1002, 1003), 0x40)
	decodeRoutes := func(b []byte) redirect {
		_, err := decode(b, 0, 0, messaging, 1, nil)
		var list redirect
		if err == nil {
			t.Fatal("redirect succeeded as an ordinary open")
		}
		if errors.As(err, &list) {
			return list
		}
		return nil
	}
	got := decodeRoutes(raw)
	if len(got) != 2 || got[0].address != "127.0.0.1:1002" || got[1].address != "127.0.0.1:1003" {
		t.Fatal("wrong redirect list")
	}
	for i := range raw {
		if decodeRoutes(raw[:i]) != nil {
			t.Fatalf("accepted short frame %d", i)
		}
	}
	for _, b := range [][]byte{
		append(bytes.Clone(raw), 0),
		append(redirectReply(t), 0x40),
		append(redirectReply(t, 0), 0x40),
		append(redirectReply(t, 1002, 2147483647), 0x40), // second candidate has subport zero
		append(redirectReply(t, make([]int, 33)...), 0x40),
	} {
		if decodeRoutes(b) != nil {
			t.Fatal("malformed route")
		}
	}
}

func TestProxyPorts(t *testing.T) {
	// Stock CE 26.10 MultiplexedSocketProvider.getPort(base, subport).
	// Empty destinations have a zero base or an explicit zero subport.
	for _, tc := range []struct {
		port int
		want string
	}{
		{1, "1"}, {65535, "65535"},
		{-65545, "1/8"}, {-2147483648, "32767/65535"},
		{2147483639, "32768/8"}, {1018167287, "50000/8"},
		{66000, "65534/65071"}, {65536, "65534/65535"},
		{0, ""}, {-1, ""}, {-9, ""}, {-65537, ""}, {2147483647, ""},
	} {
		t.Run(strconv.Itoa(tc.port), func(t *testing.T) {
			ns := request(7, 0, 1, 3)
			ns.ints(3, pofArray, 2, pofString, 9)
			ns = append(ns, "127.0.0.1"...)
			ns.ints(pofInt32, int64(tc.port), -1)
			reply, lookupErr := decodeResponse(ns, 7, 0, 1, 3, nil, true, false)
			_, redirectErr := decode(append(redirectReply(t, tc.port), 0x40), 0, 0, messaging, 1, nil)
			if tc.want == "" {
				if !errors.Is(lookupErr, errWire) || !errors.Is(redirectErr, errWire) {
					t.Fatalf("invalid port: lookup %v, redirect %v", lookupErr, redirectErr)
				}
				return
			}
			want := "127.0.0.1:" + tc.want
			if lookupErr != nil || reply.route.String() != want {
				t.Errorf("lookup: got %s, %v, want %s", reply.route, lookupErr, want)
			}
			var routes redirect
			if !errors.As(redirectErr, &routes) || len(routes) != 1 || routes[0].String() != want {
				t.Errorf("redirect: got %v, %v, want %s", []endpoint(routes), redirectErr, want)
			}
		})
	}
}

func listener(t *testing.T) *net.TCPListener {
	t.Helper()
	l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	check(t, err)
	check(t, l.SetDeadline(time.Now().Add(5*time.Second)))
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func acceptPeer(t *testing.T, l *net.TCPListener) *Session {
	t.Helper()
	conn, err := l.Accept()
	check(t, err)
	check(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	s := newSession(conn)
	t.Cleanup(s.Close)
	return s
}

func TestRedirectSelection(t *testing.T) {
	for _, scenario := range []string{"second succeeds", "exhausted", "loop", "recursive"} {
		t.Run(scenario, func(t *testing.T) {
			a, b, offline := listener(t), listener(t), listener(t)
			port := func(l *net.TCPListener) int { return l.Addr().(*net.TCPAddr).Port }
			ports := []int{port(offline)}
			switch scenario {
			case "loop":
				ports = append(ports, port(a))
			case "second succeeds", "recursive":
				ports = append(ports, port(b))
			}
			check(t, offline.Close())
			cfg := Config{Address: a.Addr().String()}
			result := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer cancel()
				c, err := Open(ctx, cfg)
				if err == nil {
					if c.Profile().Endpoint != b.Addr().String() || c.Profile().NamedCache != 10 {
						err = errors.New("wrong redirected endpoint or version")
					}
					c.Close()
				}
				result <- err
			}()
			first := acceptPeer(t, a)
			req, err := first.readFrame()
			check(t, err)
			if !bytes.HasSuffix(req, wireBytes(t, "0a6140")) {
				t.Fatal("missing redirect support")
			}
			respond(t, first, redirectReply(t, ports...))
			expectClosed(t, first)
			if scenario == "second succeeds" || scenario == "recursive" {
				next := acceptPeer(t, b)
				req, err = next.readFrame()
				check(t, err)
				if !bytes.HasSuffix(req, wireBytes(t, "0a610b6140")) {
					t.Fatal("not marked redirected")
				}
				if scenario == "recursive" {
					respond(t, next, redirectReply(t, port(a)))
				} else {
					m := versionReply("NamedCacheProtocol", 1, pofInt32, 10)
					m.ints(10, pofTrue)
					respond(t, next, m)
					expectRequest(t, next, "000b03004202")
					respond(t, next, wireBytes(t, "000c04004202034107"))
				}
				expectClosed(t, next)
			}
			if err = <-result; (err == nil) != (scenario == "second succeeds") || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("route outcome: %v", err)
			}
		})
	}
}

func TestNameServiceWire(t *testing.T) {
	cfg := Config{Address: "127.0.0.1:7574", Cluster: "c", Proxy: "s:p", TLS: &tls.Config{ServerName: "logical.test"}, Identity: []byte("private-proof-token")}
	ns, err := connectRequest(1, cfg, true, false)
	check(t, err)
	if bytes.Contains(ns, cfg.Identity) || bytes.Contains(ns, []byte("s:p")) || !bytes.Contains(ns, []byte("NameServiceProtocol")) {
		t.Fatal("credential or service confusion")
	}
	m, err := connectRequest(1, cfg, false, true)
	check(t, err)
	if !bytes.Contains(m, append(wireBytes(t, "04584b13"), cfg.Identity...)) || !bytes.Contains(m, []byte("s:p")) {
		t.Fatal("missing proxy identity")
	}
	for _, idx := range []int64{2, 3} {
		var field message
		field.token(idx, cfg.Identity)
		if !bytes.Equal(field, append([]byte{byte(idx), 0x58, 0x4b, 19}, cfg.Identity...)) {
			t.Fatal("wrong channel token")
		}
	}
	for _, tc := range []struct {
		body string
		want error
	}{
		{"6440", ErrNoService}, {"644000", errWire}, {"57014e016140", errWire}, {"57024e0161410040", errWire}, {"40", errWire}, {"4e016140", errWire},
	} {
		if _, e := decodeResponse(wireBytes(t, "07000100420303"+tc.body), 7, 0, 1, 3, nil, true, false); !errors.Is(e, tc.want) {
			t.Fatalf("%s: %v", tc.body, e)
		}
	}
	e, err := proxyEndpoint("::1", ^(7574<<16 | 8))
	check(t, err)
	if e.String() != "[::1]:7574/8" {
		t.Fatalf("extended port %s", e)
	}
	for _, host := range []string{"192.0.2.1", "localhost", "::"} {
		if (Config{}).check(endpoint{address: net.JoinHostPort(host, strconv.Itoa(7574))}) == nil {
			t.Fatal("plaintext redirect allowed")
		}
	}
}

func TestCancelBootstrap(t *testing.T) {
	for _, scenario := range []string{"NameService", "TLS", "control"} {
		t.Run(scenario, func(t *testing.T) {
			l := listener(t)
			cfg := Config{Address: l.Addr().String()}
			switch scenario {
			case "NameService":
				cfg.Cluster = "cluster"
				cfg.Proxy = "proxy"
			case "TLS":
				cfg.TLS = &tls.Config{ServerName: "extend.test"}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() { _, err := Open(ctx, cfg); result <- err }()
			peer := acceptPeer(t, l)
			if scenario == "NameService" {
				prefix := make([]byte, 8)
				_, err := io.ReadFull(peer.in, prefix)
				check(t, err)
				if !bytes.Equal(prefix, wireBytes(t, "5ac1e00000000003")) {
					t.Fatal("wrong multiplex header")
				}
			}
			if scenario == "TLS" {
				_, err := peer.in.ReadByte()
				check(t, err)
			} else {
				_, err := peer.readFrame()
				check(t, err)
			}
			cancel()
			select {
			case e := <-result:
				if !errors.Is(e, context.Canceled) || errors.Is(e, ErrUncertain) {
					t.Fatalf("cancel bootstrap: %v", e)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("blocked bootstrap")
			}
			_, err := io.Copy(io.Discard, peer.in)
			check(t, err)
		})
	}
}
