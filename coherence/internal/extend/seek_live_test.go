/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	"github.com/oracle/coherence-go-client/v2/coherence/subscriber"
	topics "github.com/oracle/coherence-go-client/v2/proto/topics"
	"google.golang.org/protobuf/proto"
)

// Use only independently qualified deployments. Ordinary stock CI still
// exercises the heads and unsupported seek paths in TestJavaTopics.
func TestJavaSeek(t *testing.T) {
	for _, protocol := range []string{"EXTEND", "GRPC"} {
		t.Run(protocol, func(t *testing.T) {
			cp := os.Getenv(protocol + "_SEEK_CLASSPATH")
			if cp == "" {
				t.Skip("set " + protocol + "_SEEK_CLASSPATH")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			defer cancel()
			grpc := protocol == "GRPC"
			opts := []func(*coherence.SessionOptions){coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithPOFMessaging(), coherence.WithRequestTimeout(10 * time.Second)}
			if grpc {
				p := port(t, 0)
				t.Setenv("SEEK_PEER_GRPC_PORT", strconv.Itoa(p))
				opts = append(opts, coherence.WithAddress(fmt.Sprintf("127.0.0.1:%d", p)))
			}
			report := filepath.Join(t.TempDir(), "positions")
			t.Setenv("SEEK_PEER_REPORT", report)
			addr, verify := startInteractivePeer(t, ctx, cp, "SeekPeer")
			var l net.Listener
			var cacheDone, subDone <-chan error
			if !grpc {
				var err error
				l, err = net.Listen("tcp4", "127.0.0.1:0")
				check(t, err)
				defer func() { _ = l.Close() }()
				cacheDone = relayPrimary(ctx, l, addr.String())
				opts = append(opts, coherence.WithTransport(coherence.TransportExtend), coherence.WithAddress(l.Addr().String()), coherence.WithVerifiedExtendSeek())
			}
			s, err := coherence.NewSession(ctx, opts...)
			check(t, err)
			defer s.Close()
			var held chan struct{}
			if !grpc {
				held = make(chan struct{})
				subDone = relayTopic(ctx, l, addr.String(), func(dst, src net.Conn) { extend.RelaySeek(dst, src, held) })
			}
			sub, err := coherence.CreateSubscriber[int64](ctx, s, "navigate", subscriber.InSubscriberGroup("move"))
			check(t, err)
			waitOwned(t, ctx, sub, 3)
			verifySeek(t, ctx, sub, verify, held)
			if grpc {
				check(t, sub.Close(ctx))
			} else {
				waitRelay(t, ctx, subDone)
			}
			verify("closed", false)
			s.Close()
			if !grpc {
				waitRelay(t, ctx, cacheDone)
			}
			verify("restart", true)
			observations, err := os.ReadFile(report)
			check(t, err)
			t.Logf("Java storage observations\n%s", observations)
			t.Log("partial and drained seek, rollback and exact Java restart verified")
		})
	}
}

func verifySeek(t *testing.T, ctx context.Context, sub coherence.Subscriber[int64], verify func(string, bool), held <-chan struct{}) {
	t.Helper()
	next := func(want int64) *topics.TopicPosition {
		t.Helper()
		rows, err := coherence.ReceiveWait(ctx, sub)
		check(t, err)
		if len(rows) != 1 || rows[0].Channel != 1 || *rows[0].Value != want {
			t.Fatalf("wanted channel 1 value %d, got %v", want, rows)
		}
		return rows[0].Position
	}
	first := next(1)
	heads, err := coherence.SubscriberHeads(ctx, sub, 1)
	check(t, err)
	if len(heads) != 1 || heads[1] == nil {
		t.Fatal(heads)
	}
	second := next(2)
	_, err = sub.Commit(ctx, 1, first)
	check(t, err)
	verify("commit", false)
	move := func(target, head *topics.TopicPosition) {
		t.Helper()
		pair, err := coherence.Seek(ctx, sub, 1, target)
		check(t, err)
		if !proto.Equal(pair.SeekedTo, target) || !proto.Equal(pair.Head, head) {
			t.Fatalf("target %v head %v, got %v", target, head, pair)
		}
	}
	move(first, second)
	if held != nil {
		if _, err = sub.Commit(ctx, 1, second); !errors.Is(err, coherence.ErrCommitRejected) {
			t.Fatalf("stale delivery: %v", err)
		}
	}
	if !proto.Equal(next(2), second) {
		t.Fatal("partial seek changed position")
	}
	verify("partial", false)
	for n := int64(3); n <= 5; n++ {
		next(n)
	}
	empty, err := sub.Receive(ctx)
	check(t, err)
	if len(empty) != 0 {
		t.Fatal("unexpected extra rows")
	}
	move(heads[1], first)
	progress, err := coherence.LastCommitted(ctx, sub)
	check(t, err)
	if progress[1] != nil {
		t.Fatalf("rewind retained progress %v", progress)
	}
	if !proto.Equal(next(1), first) || !proto.Equal(next(2), second) {
		t.Fatal("drained seek changed positions")
	}
	verify("rewind", false)
	_, err = sub.Commit(ctx, 1, second)
	check(t, err)

	if held != nil {
		third := next(3)
		_, err = sub.Commit(ctx, 1, third)
		check(t, err)
		verify("third", false)
		pending, cancel := context.WithCancel(ctx)
		defer cancel()
		result := make(chan error, 1)
		go func() { _, e := coherence.Seek(pending, sub, 1, second); result <- e }()
		select {
		case <-held:
		case e := <-result:
			t.Fatalf("early seek: %v", e)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		verify("held", false)
		cancel()
		if e := <-result; !errors.Is(e, coherence.ErrUncertainMutation) || !errors.Is(e, context.Canceled) {
			t.Fatalf("unconfirmed seek: %v", e)
		}
		t.Log("Java observed applied rollback before cancellation, client reported uncertainty")
	}
}

func waitRelay(t *testing.T, ctx context.Context, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		check(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
