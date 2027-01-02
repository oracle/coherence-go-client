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
	"net"
	"strings"
	"testing"
	"time"
)

// Accept one protocol pair or decline its service channel on a real
// loopback connection. Force both profiles to reuse the same service ID.
func openProfile(t *testing.T, l *net.TCPListener, profile string, refuse bool) *Session {
	t.Helper()
	s := acceptPeer(t, l)
	b, err := s.readFrame()
	check(t, err)
	for _, name := range []string{"Cache", "Topic"} {
		for _, id := range []string{name + "ServiceProtocol", "Named" + name + "Protocol"} {
			if bytes.Contains(b, []byte(id)) != (profile == name) {
				t.Fatalf("wrong negotiation for %s: %x", profile, b)
			}
		}
	}
	m := request(0, 0, 4, 1)
	m.ints(3, pofArray, 2, 14, 0, 0, pofInt64, 1, -1, 14, 0, 0, pofInt64, 2, -1)
	respond(t, s, m)
	ch, err := s.readFrame()
	check(t, err)
	if !bytes.Contains(ch, []byte(profile+"ServiceProxy")) {
		t.Fatalf("wrong receiver %x", ch)
	}
	if refuse {
		respond(t, s, wireBytes(t, "000c0400420201610364"))
		expectClosed(t, s)
	} else {
		respond(t, s, wireBytes(t, "000c04004202034102"))
	}
	return s
}

func TestTopicServiceIsolation(t *testing.T) {
	t.Run("connection refused", func(t *testing.T) {
		l := listener(t)
		result := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			client, err := OpenMessaging(ctx, Config{Address: l.Addr().String()})
			if client != nil {
				client.Close()
			}
			result <- err
		}()
		peer := acceptPeer(t, l)
		_, err := peer.readFrame()
		check(t, err)
		respond(t, peer, wireBytes(t, "00000400420101610364"))
		expectClosed(t, peer)
		if err = <-result; !errors.Is(err, errRejected) || errors.Is(err, errCacheServiceUnavailable) {
			t.Fatalf("connection refusal must stop negotiation: %v", err)
		}
	})
	for _, missing := range []string{"Topic", "Cache"} {
		t.Run(missing, func(t *testing.T) {
			l := listener(t)
			result := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				c, err := OpenMessaging(ctx, Config{Address: l.Addr().String()})
				if err != nil {
					result <- err
					return
				}
				defer c.Close()
				ch, err := c.Topic(ctx, "orders", 0)
				if missing == "Cache" {
					if err == nil {
						defer ch.Close()
						ch.Start(func(string) {})
						var count int32
						count, err = ch.Count(ctx)
						if err == nil && (count != 3 || c.Profile().Generation != 0) {
							err = errors.New("unexpected cache capability or topic result")
						}
					}
				} else {
					if !errors.Is(err, ErrTopicsUnavailable) || c.HasTopicChannels() {
						result <- errors.New("missing Topics accepted")
						return
					}
					h, e := c.Ensure(ctx, "test")
					err = e
					if err == nil {
						var n int
						n, err = h.Size(ctx)
						if err == nil && (n != 42 || c.Profile().Generation != 1) {
							err = errors.New("cache not retained")
						}
					}
				}
				result <- err
			}()
			cache := openProfile(t, l, "Cache", missing == "Cache")
			if missing == "Cache" {
				expectClosed(t, openProfile(t, l, "Topic", false))
			}
			servicePeer := openProfile(t, l, "Topic", missing == "Topic")
			peer, proto, ensure := cache, "NamedCacheProtocol", "020102004203"
			if missing == "Cache" {
				peer, proto, ensure = servicePeer, "NamedTopicProtocol", "020501004203"
			}
			expectRequest(t, peer, ensure)
			version := int64(2)
			if missing == "Cache" {
				version = 1
			}
			m := request(2, 0, version, 3)
			check(t, m.field(3, "channel:7#"+proto))
			respond(t, peer, m)
			expectRequest(t, peer, "000d03004204014107")
			respond(t, peer, wireBytes(t, "000e04004204034107"))
			if missing == "Topic" {
				expectRequest(t, peer, "07010d004205")
				respond(t, peer, wireBytes(t, "07000d00420503412a"))
			} else {
				expectRequest(t, peer, "020101004205")
				respond(t, peer, wireBytes(t, "020001004205034103"))
			}
			check(t, <-result)
			expectClosed(t, peer)
		})
	}
}

// CE 26.10 payloads from a two-value publish, a simple receive and a
// successful commit. Inputs are independent of the request encoder.
const (
	publishedPair = "9e0800004101016b025902009c080000410101840900004295034040019c08000041010184090000429503016a4040400441baff7f05429503069d0800004e0753756363657373404040"
	receivedPair  = "a2080000564c021112410315412a0a019503009fe4dea6da681112410315412b0a019503019fe4dea6da6802a10800004e075375636365737340038409000042400141bfffffff0f404040"
	commitOK      = "570286090100410001840900004295034002870900004e09436f6d6d69747465644003644084090000429503016a4040"
)

func TestTopicWire(t *testing.T) {
	pos := Position{Page: 213}
	parse := func(b []byte, read func(*decoder)) error {
		d := decoder{Reader: bytes.NewReader(b)}
		read(&d)
		return d.topicEnd()
	}
	for _, tc := range []struct {
		name, hex string
		read      func(*decoder)
	}{
		{"publish", publishedPair, func(d *decoder) {
			v := d.published(1, 2)
			if len(v.Positions) != 2 || v.Positions[0] != pos || v.Positions[1] != (Position{213, 1}) {
				d.err = errWire
			}
		}},
		{"receive", receivedPair, func(d *decoder) {
			v := d.received(2)
			if len(v) != 2 || v[0].Position != pos || v[1].Channel != 1 || !bytes.Equal(v[1].Value, []byte{21, 65, 43}) {
				d.err = errWire
			}
		}},
		{"commit", commitOK, func(d *decoder) {
			v := d.committed(0, pos)
			if v.Status != "Committed" || v.Head != (Position{213, 1}) {
				d.err = errWire
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orig := wireBytes(t, tc.hex)
			check(t, parse(orig, tc.read))
			for i := range orig {
				if parse(orig[:i], tc.read) == nil {
					t.Fatalf("accepted truncation at %d", i)
				}
			}
			if parse(append(orig, 0), tc.read) == nil {
				t.Fatal("accepted trailing data")
			}
		})
	}
	for _, tc := range []struct {
		body string
		read func(*decoder)
	}{
		{commitOK, func(d *decoder) { d.committed(1, pos) }},
		{commitOK, func(d *decoder) { d.committed(0, Position{213, 1}) }},
		{receivedPair, func(d *decoder) { d.received(1) }},
		{strings.Replace(receivedPair, "1241", "1240", 1), func(d *decoder) { d.received(2) }},
		{strings.Replace(receivedPair, "9503019f", "9503009f", 1), func(d *decoder) { d.received(2) }},
		{publishedPair, func(d *decoder) { d.published(0, 2) }},
		{publishedPair, func(d *decoder) { d.published(1, 3) }},
		{strings.Replace(publishedPair, "019c08", "009c08", 1), func(d *decoder) { d.published(1, 2) }},
	} {
		if parse(wireBytes(t, tc.body), tc.read) == nil {
			t.Fatal("accepted inconsistent topic result")
		}
	}
	rejected := strings.Replace(commitOK, "09436f6d6d6974746564400364", "0852656a656374656440030000004e0141014e014202564e00036440", 1)
	check(t, parse(wireBytes(t, rejected), func(d *decoder) {
		if d.committed(0, pos).Status != "Rejected" {
			t.Fatal("lost rejection")
		}
	}))
	malformed := wireBytes(t, strings.Replace(rejected, "02564e00", "02564e01", 1))
	if parse(malformed, func(d *decoder) { d.committed(0, pos) }) == nil {
		t.Fatal("accepted truncated exception")
	}
	full := strings.Replace(publishedPair, "0753756363657373", "09546f70696346756c6c", 1)
	check(t, parse(wireBytes(t, full), func(d *decoder) {
		v := d.published(1, 3)
		if len(v.Positions) != 2 || v.Status != "TopicFull" {
			t.Fatal("lost confirmed prefix")
		}
	}))
}

func pipeTopic(t *testing.T) (*TopicChannel, *Session) {
	t.Helper()
	s, peer := newGeneration(t)
	client := clientFor(nil)
	ch := &TopicChannel{client: client, s: s, kind: ensureSimpleSubscriber, id: 7, group: "g", delivered: make(map[delivery]struct{}), lastCommit: make(map[int32]Position), done: make(chan struct{}), stop: context.AfterFunc(client.life, s.Close)}
	ch.Start(func(string) {})
	t.Cleanup(func() { client.Close(); <-ch.done })
	return ch, peer
}

func TestTopicCancel(t *testing.T) {
	for _, test := range []string{"commit", "receive", "session close", "late owner", "connector loss", "revoked during commit", "wrong version", "wrong response", "wrong channel", "wrong event"} {
		t.Run(test, func(t *testing.T) {
			ch, peer := pipeTopic(t)
			result := make(chan error, 1)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() { _, err := ch.Receive(ctx, 2); result <- err }()
			expectRequest(t, peer, "071a01004201")
			switch test {
			case "wrong version", "wrong response", "wrong channel", "wrong event":
				head := map[string]string{"wrong version": "07000200420103", "wrong response": "07000100420203", "wrong channel": "08000100420103", "wrong event": "0719010a4109"}[test]
				respond(t, peer, wireBytes(t, head+strings.TrimSuffix(receivedPair, "40")))
				if err := <-result; err == nil {
					t.Fatal("accepted mismatched response")
				}
			case "session close":
				ch.client.Close()
				if err := <-result; err == nil {
					t.Fatal("session close left receive successful")
				}
			case "receive":
				cancel()
				if err := <-result; !errors.Is(err, context.Canceled) || errors.Is(err, ErrUncertain) {
					t.Fatal(err)
				}
			default:
				respond(t, peer, wireBytes(t, "07000100420103"+strings.TrimSuffix(receivedPair, "40")))
				check(t, <-result)
				if test == "late owner" || test == "connector loss" {
					// Reacquire the same numeric channel without a new delivery.
					if test == "connector loss" {
						respond(t, peer, wireBytes(t, "0719010a4108"))
					} else {
						respond(t, peer, wireBytes(t, "0719010a41010c56410100"))
					}
					respond(t, peer, wireBytes(t, "0719010a41010c56410101"))
				}
				go func() {
					r, err := ch.Commit(ctx, 1, Position{213, 1})
					if test == "revoked during commit" && err == nil && r.Status != "Unowned" {
						err = errors.New("commit crossed revocation")
					}
					result <- err
				}()
				expectRequest(t, peer, "070d01004202")
				respond(t, peer, wireBytes(t, "0700010042020355014101"))
				if test == "late owner" || test == "connector loss" {
					if err := <-result; !errors.Is(err, ErrRejectedCommit) {
						t.Fatalf("reused old position: %v", err)
					}
					ch.Close()
				} else {
					expectRequest(t, peer, "071101004203")
					if test == "revoked during commit" {
						respond(t, peer, wireBytes(t, "0719010a4102"))
						ack := strings.Replace(commitOK, "4100018409000042950340", "41010184090000429503016a40", 1)
						respond(t, peer, wireBytes(t, "07000100420303"+strings.TrimSuffix(ack, "40")))
						check(t, <-result)
						ch.Close()
						expectClosed(t, peer)
						return
					}
					cancel()
					if err := <-result; !errors.Is(err, context.Canceled) || !errors.Is(err, ErrUncertain) {
						t.Fatal(err)
					}
				}
			}
			expectClosed(t, peer)
		})
	}
}
