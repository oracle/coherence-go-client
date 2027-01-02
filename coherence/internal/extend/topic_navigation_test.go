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
)

// Captured NamedTopic 1 values. Java returns one position map at property 3
// for heads but an entry set at property 5 for seek.
const (
	seekOK      = "026b055b0141018d09010084090000428103016a4001840900004281034040"
	ownedOne    = "0355014101"
	boundaryOne = "410184090000428103016840"
	tailOne     = "410184090000428103016d40"
)

func TestSubscriberHeads(t *testing.T) {
	for _, fault := range []string{"selected", "all", "empty", "no owner", "negative tail", "missing", "duplicate", "wrong key", "wrong boundary", "late allocation"} {
		t.Run(fault, func(t *testing.T) {
			ch, peer := pipeTopic(t)
			var channels = []int32{1}
			if fault == "all" {
				channels = nil
			}
			done := make(chan error, 1)
			var heads map[int32]Position
			go func() { var err error; heads, err = ch.Heads(t.Context(), channels); done <- err }()
			expectRequest(t, peer, "070d01004201")
			if fault == "no owner" {
				respond(t, peer, wireBytes(t, "0700010042010355014100"))
				if !errors.Is(<-done, ErrNotOwner) {
					t.Fatal("unowned query")
				}
				return
			}
			respond(t, peer, wireBytes(t, "070001004201"+ownedOne))
			expectRequest(t, peer, "071601004202")
			tails := "5b0241008409000042810340" + tailOne
			switch fault {
			case "empty":
				tails = "5b00"
			case "negative tail":
				tails = "5b01410184090000424240"
			}
			respond(t, peer, wireBytes(t, "07000100420203"+tails))
			if fault == "empty" || fault == "negative tail" {
				if err := <-done; (err == nil) != (fault == "empty") || len(heads) != 0 {
					t.Fatalf("heads %v: %v", heads, err)
				}
				return
			}
			expectRequest(t, peer, "0715010042030a5841010140")
			result := "5b01" + boundaryOne
			switch fault {
			case "missing":
				result = "5b00"
			case "duplicate":
				result = "5b02" + boundaryOne + boundaryOne
			case "wrong key":
				result = "5b014100" + boundaryOne[4:]
			case "wrong boundary":
				result = "5b01" + tailOne
			case "late allocation":
				respond(t, peer, wireBytes(t, "0719010a4108"))
			}
			respond(t, peer, wireBytes(t, "07000100420303"+result))
			err := <-done
			if fault == "all" || fault == "selected" {
				check(t, err)
				if len(heads) != 1 || heads[1] != (Position{193, -1}) {
					t.Fatal(heads)
				}
			} else if err == nil || heads != nil {
				t.Fatalf("invalid heads %v: %v", heads, err)
			}
		})
	}
}

func TestSubscriberSeek(t *testing.T) {
	for _, fault := range []string{"success", "clamped", "no owner", "wrong id", "wrong format", "wrong channel", "wrong result", "truncated", "trailing", "invalid position", "lost", "reassigned", "disconnect", "canceled", "progress ahead", "lost progress", "progress revoked"} {
		t.Run(fault, func(t *testing.T) {
			ch, peer := pipeTopic(t)
			target := Position{193, 0}
			if fault == "clamped" {
				target = Position{1 << 56, 122}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var head, actual Position
			done := make(chan error, 1)
			go func() { var err error; head, actual, err = ch.Seek(ctx, 1, target); done <- err }()
			expectRequest(t, peer, "070d01004201")
			if fault == "no owner" {
				respond(t, peer, wireBytes(t, "0700010042010355014100"))
				if err := <-done; !errors.Is(err, ErrNotOwner) || errors.Is(err, ErrUncertain) {
					t.Fatalf("unowned seek: %v", err)
				}
				ch.Close()
				expectClosed(t, peer)
				return
			}
			respond(t, peer, wireBytes(t, "070001004201"+ownedOne))
			if fault == "clamped" {
				expectRequest(t, peer, "0717010042020b5b01410184090000428080808080808080020141ba014040")
			} else {
				expectRequest(t, peer, "0717010042020b5b014101840900004281030141004040")
			}
			seekResponse(t, peer, cancel, fault)
			err := <-done
			if fault == "success" || fault == "clamped" {
				check(t, err)
				if head != (Position{193, 1}) || actual != (Position{193, 0}) {
					t.Fatalf("%v, %v", head, actual)
				}
				return
			}
			if err == nil || head != (Position{}) || actual != (Position{}) {
				t.Fatalf("invalid result %v %v %v", head, actual, err)
			}
			if strings.Contains(fault, "progress") {
				if !errors.Is(err, ErrUncertain) || !ch.Closed() {
					t.Fatalf("acknowledged seek, invalid progress: %v", err)
				}
			} else if !errors.Is(err, ErrUncertain) {
				t.Fatalf("unconfirmed seek: %v", err)
			}
			if fault == "canceled" && !errors.Is(err, context.Canceled) {
				t.Fatalf("lost cause: %v", err)
			}
			if fault != "lost" && fault != "lost progress" {
				expectClosed(t, peer)
			}
		})
	}
}

func seekResponse(t *testing.T, peer *Session, cancel context.CancelFunc, fault string) {
	t.Helper()
	msg := "070001004202" + seekOK
	switch fault {
	case "lost":
		peer.Close()
		return
	case "canceled":
		cancel()
		return
	case "wrong id":
		msg = "070001004203" + seekOK
	case "wrong format":
		msg = "07000100420203" + seekOK[6:]
	case "wrong channel":
		msg = strings.Replace(msg, "5b014101", "5b014102", 1)
	case "wrong result":
		msg = strings.Replace(msg, "8d0901", "8d0902", 1)
	case "truncated":
		msg = msg[:len(msg)-2]
	case "trailing":
		msg += "40"
	case "invalid position":
		msg = strings.Replace(msg, "016a40", "016840", 1)
	case "reassigned":
		respond(t, peer, wireBytes(t, "0719010a4102"))
		respond(t, peer, wireBytes(t, "0719010a41010c56410101"))
	case "disconnect":
		respond(t, peer, wireBytes(t, "0719010a4108"))
	}
	respond(t, peer, wireBytes(t, msg))
	if fault != "success" && fault != "clamped" && !strings.Contains(fault, "progress") {
		return
	}
	expectRequest(t, peer, "071401004203")
	switch fault {
	case "lost progress":
		peer.Close()
	case "progress ahead":
		respond(t, peer, wireBytes(t, "070001004203035b01"+tailOne))
	default:
		if fault == "progress revoked" {
			respond(t, peer, wireBytes(t, "0719010a4108"))
		}
		respond(t, peer, wireBytes(t, "070001004203035b00"))
	}
}

func TestSubscriberSeekOnlyRevokesTarget(t *testing.T) {
	ch, peer := pipeTopic(t)
	p := Position{193, 1}
	for _, id := range []int32{1, 2} {
		ch.delivered[delivery{id, p}] = struct{}{}
		ch.lastCommit[id] = Position{193, 0}
	}
	done := make(chan error, 1)
	go func() {
		_, _, err := ch.Seek(t.Context(), 1, Position{193, 0})
		done <- err
	}()
	expectRequest(t, peer, "070d01004201")
	respond(t, peer, wireBytes(t, "07000100420103550241014102"))
	expectRequest(t, peer, "0717010042020b5b014101840900004281030141004040")
	seekResponse(t, peer, func() {}, "success")
	check(t, <-done)
	if _, ok := ch.delivered[delivery{2, p}]; !ok || len(ch.delivered) != 1 || len(ch.lastCommit) != 1 || ch.lastCommit[2] != (Position{193, 0}) {
		t.Fatalf("remaining receipts %v, progress %v", ch.delivered, ch.lastCommit)
	}
}

// RelaySeek forwards the first two seeks in TestJavaSeek. Keep the socket
// open but withhold the final rollback confirmation until the client cancels.
func RelaySeek(dst, src net.Conn, held chan<- struct{}) {
	s := newSession(src)
	seeks := 0
	for {
		frame, err := s.readFrame()
		if err != nil {
			return
		}
		d := decoder{Reader: bytes.NewReader(frame)}
		if ch, kind := d.number(32), d.number(32); ch > 0 && kind == 0 {
			d.expect(1, 0, pofInt64)
			d.number(64)
			d.expect(2, entrySetFormat, 5)
			if d.err == nil {
				seeks++
				if seeks == 3 {
					close(held)
					return
				}
			}
		}
		if _, err = dst.Write(append(packed(nil, int64(len(frame))), frame...)); err != nil {
			return
		}
	}
}
