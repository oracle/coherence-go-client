/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"time"
)

// Config is the immutable connection policy for every generation. A nonempty
// cluster selects a dedicated, temporary NameService connection.
type Config struct {
	topics   bool
	Address  string
	Cluster  string
	Proxy    string
	TLS      *tls.Config
	Identity []byte
}

var ErrNoService = errors.New("Extend proxy service was not found")

func (c Config) validate() error {
	if c.Cluster != "" && c.Proxy == "" {
		return errors.New("Extend discovery requires a proxy service")
	}
	if len(c.Identity) > maxFrame/2 || c.Identity != nil && (len(c.Identity) == 0 || c.TLS == nil) {
		return errors.New("Extend identity requires a nonempty token and TLS")
	}
	if c.TLS != nil && (c.TLS.ServerName == "" || c.TLS.InsecureSkipVerify) {
		return errors.New("Extend TLS requires verified server identity")
	}
	return c.check(endpoint{address: c.Address})
}

type endpoint struct {
	address string
	subport int
}

func (e endpoint) String() string {
	if e.subport != 0 {
		return fmt.Sprintf("%s/%d", e.address, e.subport)
	}
	return e.address
}

func (c Config) check(e endpoint) error {
	host, port, err := net.SplitHostPort(e.address)
	p, perr := strconv.ParseUint(port, 10, 16)
	if err != nil || perr != nil || p == 0 || host == "" || strings.ContainsAny(host, " /\\?#@\t\r\n") {
		return errors.New("expected Extend host and port")
	}
	if c.TLS == nil {
		ip, err := netip.ParseAddr(host)
		if err != nil || !ip.IsLoopback() {
			return errors.New("plaintext Extend requires a numeric loopback address")
		}
	}
	return nil
}

// Java's MultiplexedSocketProvider identifies extended ports by a nonzero
// high word. Base ports above 32767 produce positive packed values.
func proxyEndpoint(host string, port int32) (endpoint, error) {
	var sub int
	if uint32(port)>>16 != 0 {
		parts := ^uint32(port)
		sub = int(parts & 0xffff)
		port = int32(parts >> 16)
		if sub == 0 {
			return endpoint{}, errWire
		}
	}
	if port == 0 || len(host) == 0 || len(host) > 255 {
		return endpoint{}, errWire
	}
	return endpoint{net.JoinHostPort(host, strconv.Itoa(int(port))), sub}, nil
}

type redirect []endpoint

func (redirect) Error() string { return "Extend proxy redirected connection" }

// connect tries an ordered redirect list only on an explicit OpenConnection
// redirect. An application operation has not yet been dispatched.
func (c Config) connect(ctx context.Context) (*Session, error) {
	target := endpoint{address: c.Address}
	var err error
	if c.Cluster != "" {
		target, err = c.lookup(ctx)
		if err != nil {
			return nil, fmt.Errorf("Extend NameService: %w", err)
		}
	}
	s, err := c.dial(ctx, target, false, false)
	var routes redirect
	if !errors.As(err, &routes) {
		return s, err
	}
	seen := map[endpoint]bool{target: true}
	for _, e := range routes {
		if seen[e] {
			return nil, fmt.Errorf("%w: redirect loop", errWire)
		}
		seen[e] = true
		if err = c.check(e); err != nil {
			return nil, err
		}
	}
	for _, e := range routes {
		s, err = c.dial(ctx, e, false, true)
		if err == nil {
			return s, nil
		}
		if errors.As(err, &routes) {
			return nil, fmt.Errorf("%w: recursive redirect", errWire)
		}
		if ctx.Err() != nil {
			return nil, contextError(ctx)
		}
		// Only an unavailable route permits the next candidate. Stop on
		// TLS, authentication, protocol or server refusal.
		var dialErr *net.OpError
		if !errors.As(err, &dialErr) || dialErr.Op != "dial" {
			return nil, err
		}
	}
	return nil, fmt.Errorf("Extend redirect failed: %w", err)
}

func (c Config) lookup(ctx context.Context) (endpoint, error) {
	s, err := c.dial(ctx, endpoint{address: c.Address, subport: 3}, true, false)
	if err != nil {
		return endpoint{}, err
	}
	defer s.Close()
	s.next++
	m := request(s.serviceID, 1, 1, s.next)
	if err = m.field(1, c.Proxy); err != nil {
		return endpoint{}, err
	}
	r, err := s.exchange(ctx, m, s.serviceID, 0, 1, nil, false)
	return r.route, err
}

func (c Config) dial(ctx context.Context, e endpoint, ns, redirected bool) (*Session, error) {
	if err := c.check(e); err != nil {
		return nil, err
	}
	raw, err := new(net.Dialer).DialContext(ctx, "tcp", e.address)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stop()
	fail := func(err error) (*Session, error) {
		_ = raw.Close()
		if ctx.Err() != nil {
			return nil, contextError(ctx)
		}
		return nil, err
	}
	if deadline, ok := ctx.Deadline(); ok {
		if err = raw.SetDeadline(deadline); err != nil {
			return fail(err)
		}
	} else if err = raw.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return fail(err)
	}
	if e.subport != 0 {
		var prefix [8]byte
		binary.BigEndian.PutUint32(prefix[:], 0x5ac1e000)
		binary.BigEndian.PutUint32(prefix[4:], uint32(e.subport))
		if n, err := raw.Write(prefix[:]); err != nil {
			return fail(err)
		} else if n != len(prefix) {
			return fail(io.ErrShortWrite)
		}
	}
	conn := raw
	if !ns && c.TLS != nil {
		secure := tls.Client(raw, c.TLS)
		if err = secure.HandshakeContext(ctx); err != nil {
			return fail(fmt.Errorf("Extend TLS: %w", err))
		}
		conn = secure
	}
	s := newSession(conn)
	s.profile.Endpoint = (endpoint{address: raw.RemoteAddr().String(), subport: e.subport}).String()
	s.ns = ns
	s.redirected = redirected
	if !ns {
		s.identity = c.Identity
	}
	if err = s.open(ctx, c, redirected); err != nil {
		return fail(err)
	}
	if !stop() || ctx.Err() != nil {
		return fail(contextError(ctx))
	}
	return s, nil
}
