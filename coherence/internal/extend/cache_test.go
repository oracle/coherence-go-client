/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func encoded(t *testing.T, v any) pof.RawValue {
	t.Helper()
	raw, err := pof.Encode(v)
	check(t, err)
	return raw
}

func stringKey(t *testing.T, s string) []byte {
	t.Helper()
	key, err := pof.NewKeySerializer[string](nil).Serialize(s)
	check(t, err)
	return key
}

func pipeCache(t *testing.T) (*Cache, *Session) {
	t.Helper()
	local, remote := net.Pipe()
	client, peer := newSession(local), newSession(remote)
	t.Cleanup(client.Close)
	t.Cleanup(peer.Close)
	check(t, remote.SetDeadline(time.Now().Add(5*time.Second)))
	client.serviceID = 2
	client.profile = Profile{Messaging: messaging, Service: serviceMin, NamedCache: namedCacheMin}
	c := &Cache{session: client, name: "parcels", id: 7}
	client.caches[c.name] = c
	return c, peer
}

func expectRequest(t *testing.T, peer *Session, prefix string) {
	t.Helper()
	b, err := peer.readFrame()
	check(t, err)
	if !bytes.HasPrefix(b, wireBytes(t, prefix)) {
		t.Fatalf("wrong request %x, expected prefix %s", b, prefix)
	}
}

func respond(t *testing.T, peer *Session, body message) {
	t.Helper()
	frame, err := body.frame()
	check(t, err)
	_, err = peer.conn.Write(frame)
	check(t, err)
}

func expectClosed(t *testing.T, peer *Session) {
	t.Helper()
	if b, err := peer.readFrame(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected connection retirement without replay, got %x, %v", b, err)
	}
}

func TestDirectAddressOnly(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:0", "192.0.2.1:1234", "[::]:1234"} {
		if s, err := Dial(t.Context(), netip.MustParseAddrPort(addr)); s != nil || err == nil {
			t.Fatalf("accepted %s", addr)
		}
	}
}

func TestEnsureChecksChannel(t *testing.T) {
	for _, tc := range []struct {
		name, uri string
		accept    bool
	}{
		{"noncanonical", "channel:08#NamedCacheProtocol", false},
		{"wrong service", "channel:8#Other", false},
		{"control", "channel:0#NamedCacheProtocol", false},
		{"service", "channel:2#NamedCacheProtocol", false},
		{"in use", "channel:7#NamedCacheProtocol", false},
		{"confirmation mismatch", "channel:8#NamedCacheProtocol", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, peer := pipeCache(t)
			done := make(chan error, 1)
			go func() {
				_, err := c.session.Ensure(t.Context(), "other")
				done <- err
			}()
			expectRequest(t, peer, "020101004201")
			m := message(wireBytes(t, "020001004201"))
			check(t, m.field(3, tc.uri))
			respond(t, peer, m)
			if tc.accept {
				expectRequest(t, peer, "000d03004202014108")
				respond(t, peer, wireBytes(t, "000e04004202034109"))
			}
			if err := <-done; !errors.Is(err, errWire) {
				t.Fatalf("wrong channel accepted: %v", err)
			}
			expectClosed(t, peer)
		})
	}
}

func TestNoDispatchBeforeAdmission(t *testing.T) {
	c, peer := pipeCache(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	k, v := stringKey(t, "k"), encoded(t, "v").Bytes()
	if _, err := c.Put(ctx, k, v); !errors.Is(err, context.Canceled) || errors.Is(err, ErrUncertain) {
		t.Fatalf("canceled before dispatch: %v", err)
	}
	if _, err := c.Remove(t.Context(), nil); err == nil || errors.Is(err, ErrUncertain) {
		t.Fatalf("missing key: %v", err)
	}
	if _, err := c.Put(t.Context(), k, nil); err == nil || errors.Is(err, ErrUncertain) {
		t.Fatalf("missing value: %v", err)
	}
	// The first bytes reaching the peer must belong to this read.
	done := make(chan error, 1)
	go func() {
		_, found, err := c.Lookup(t.Context(), k)
		if found {
			err = errors.New("unexpected row")
		}
		done <- err
	}()
	expectRequest(t, peer, "07150a004201")
	respond(t, peer, wireBytes(t, "07000a004201035b00"))
	check(t, <-done)
}

func TestUncertainWrite(t *testing.T) {
	for _, scenario := range []string{"partial send", "lost reply", "cancel", "mismatched reply", "invalid reply", "close"} {
		t.Run(scenario, func(t *testing.T) {
			c, peer := pipeCache(t)
			cause := errors.New("stop after dispatch")
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			k, v := stringKey(t, "k"), encoded(t, "v").Bytes()
			done := make(chan error, 1)
			go func() { _, err := c.Put(ctx, k, v); done <- err }()
			if scenario == "partial send" {
				// Consume only the length byte. The peer closes mid-write.
				_, err := io.ReadFull(peer.conn, make([]byte, 1))
				check(t, err)
				peer.Close()
			} else {
				expectRequest(t, peer, "07050a004201")
				switch scenario {
				case "lost reply":
					peer.Close()
				case "cancel":
					cancel(cause)
				case "close":
					c.session.Close()
				case "mismatched reply":
					respond(t, peer, wireBytes(t, "07000a0042020364"))
				case "invalid reply":
					respond(t, peer, wireBytes(t, "07000a004201035b00"))
				}
			}
			err := <-done
			if !errors.Is(err, ErrUncertain) || (scenario == "cancel" && (!errors.Is(err, context.Canceled) || !errors.Is(err, cause))) {
				t.Fatalf("expected uncertain mutation, got %v", err)
			}
			if _, err := c.Remove(t.Context(), k); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("unexpected reuse after failure: %v", err)
			}
			if scenario != "partial send" && scenario != "lost reply" {
				expectClosed(t, peer)
			}
		})
	}
}

func TestCancelQueuedWrite(t *testing.T) {
	c, peer := pipeCache(t)
	k := stringKey(t, "k")
	read := make(chan error, 1)
	go func() {
		_, _, err := c.Lookup(t.Context(), k)
		read <- err
	}()
	expectRequest(t, peer, "07150a004201")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := c.Remove(ctx, k); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrUncertain) {
		t.Fatalf("queued write: %v", err)
	}
	respond(t, peer, wireBytes(t, "07000a004201035b00"))
	check(t, <-read)
	c.session.Close()
	expectClosed(t, peer)
}

// A failure flag on the matching cache channel and request is a peer
// rejection. A mismatched response cannot settle the operation.
func TestMatchingMutationRefusal(t *testing.T) {
	c, peer := pipeCache(t)
	k, v := stringKey(t, "k"), encoded(t, "v").Bytes()
	done := make(chan error, 1)
	go func() { _, err := c.Put(t.Context(), k, v); done <- err }()
	expectRequest(t, peer, "07050a004201")
	respond(t, peer, wireBytes(t, "07000a00420101610364"))
	if err := <-done; !errors.Is(err, errRejected) || errors.Is(err, ErrUncertain) {
		t.Fatal(err)
	}
	expectClosed(t, peer)
}
