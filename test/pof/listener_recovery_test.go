/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestLiveListenerRecovery(t *testing.T) {
	address := os.Getenv("GO_POF_TEST_ADDRESS")
	if address == "" {
		t.Skip("requires an isolated conversion fixture")
	}
	for _, format := range []string{"json", "json-invalidate", "pof", "pof-invalidate", "pof-refresh"} {
		for _, storage := range []string{"pof", "java"} {
			t.Run(format+"/"+storage, func(t *testing.T) { testListeners(t, address, format, storage) })
		}
	}
}

func testListeners(t *testing.T, address, format, storage string) {
	strategy := coherence.ListenAll
	near := format != "pof"
	format = strings.TrimSuffix(format, "-refresh")
	if base, ok := strings.CutSuffix(format, "-invalidate"); ok {
		format = base
		strategy = coherence.ListenAllInvalidate
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	relay := &gapRelay{conn: conn}
	start := func(addr string) (*grpc.Server, string) {
		l, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		server := grpc.NewServer(grpc.UnknownServiceHandler(relay.forward))
		t.Cleanup(server.Stop)
		go func() { _ = server.Serve(l) }()
		return server, l.Addr().String()
	}
	server, endpoint := start("127.0.0.1:0")
	open := func(addr string) *coherence.Session {
		s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat(format))
		if err != nil {
			t.Fatal(err)
		}
		checkNegotiated(t, s, format)
		return s
	}
	peer := open(address)
	defer peer.Close()
	reader := open(endpoint)
	defer reader.Close()
	name := storage + "-listeners-" + uuid.NewString()
	var options []func(*coherence.CacheOptions)
	if near {
		options = append(options, coherence.WithNearCache(&coherence.NearCacheOptions{HighUnits: 10, InvalidationStrategy: strategy}))
	}
	cache, err := coherence.GetNamedCache[string, int32](reader, name, options...)
	if err != nil {
		t.Fatal(err)
	}
	same, err := coherence.GetNamedMap[string, int32](reader, name)
	if err != nil {
		t.Fatal(err)
	}
	other, err := coherence.GetNamedMap[string, int32](reader, name+"-2")
	if err != nil {
		t.Fatal(err)
	}
	var writers []coherence.NamedMap[string, int32]
	for _, n := range []string{name, name + "-2"} {
		writer, err := coherence.GetNamedMap[string, int32](peer, n)
		if err != nil {
			t.Fatal(err)
		}
		writers = append(writers, writer)
	}
	put := func(value int32) {
		for _, writer := range writers {
			if _, err := writer.Put(ctx, "a", value); err != nil {
				t.Fatal(err)
			}
		}
	}
	put(12)
	read := func(want int32) {
		value, err := cache.Get(ctx, "a")
		if err != nil || value == nil || *value != want {
			t.Fatalf("cache read after gap, expected %d, got %v (%v)", want, value, err)
		}
	}
	read(12)
	first, err := coherence.NewContinuousQueryCache(ctx, cache, aboveTen())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := coherence.NewContinuousQueryCache(ctx, other, aboveTen())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	predicate := aboveTen()
	var received []chan int32
	listen := func() coherence.MapListener[string, int32] {
		values := make(chan int32, 12)
		received = append(received, values)
		return coherence.NewMapListener[string, int32]().OnUpdated(func(e coherence.MapEvent[string, int32]) {
			value, err := e.NewValue()
			if err != nil || value == nil {
				values <- -1
				return
			}
			values <- *value
		})
	}
	removed := listen()
	if err = cache.AddKeyListener(ctx, removed, "a"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = cache.AddKeyListener(ctx, listen(), "a"); err != nil {
			t.Fatal(err)
		}
		if err = same.AddKeyListener(ctx, listen(), "a"); err != nil {
			t.Fatal(err)
		}
		if err = other.AddFilterListener(ctx, listen(), predicate); err != nil {
			t.Fatal(err)
		}
	}
	if err = cache.RemoveKeyListener(ctx, removed, "a"); err != nil {
		t.Fatal(err)
	}
	expected := func(value int32) {
		put(value)
		for i, ch := range received[1:] {
			select {
			case got := <-ch:
				if got != value {
					t.Fatalf("listener %d: got %d want %d", i, got, value)
				}
			case <-time.After(4 * time.Second):
				t.Fatalf("listener %d missed %d", i, value)
			}
		}
		if len(received[0]) != 0 {
			t.Fatal("removed listener restored")
		}
	}
	expected(13)
	// v1 has one session cache stream and two private views. v0 has
	// three per-handle streams and the two private views.
	streams := int32(3)
	if reader.GetProtocolVersion() == 0 {
		streams = 5
	}
	for round := int32(1); round <= 6; round++ {
		before := relay.opened.Load()
		lost := 20 + round*2
		if round <= 3 {
			// Fail only Recv while the connection remains Ready.
			relay.generation.Add(1)
			put(lost)
		} else {
			// Drop the transport itself. Mutate through the peer before
			// the reader can reconnect to this address.
			server.Stop()
			put(lost)
			server, _ = start(endpoint)
		}
		for _, view := range []*intView{first, second} {
			awaitView(t, view, map[string]int32{"a": lost})
			if view.Status().ResyncCount != uint64(round) {
				t.Fatal(view.Status())
			}
		}
		deadline := time.Now().Add(6 * time.Second)
		for relay.opened.Load() < before+streams && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		for _, m := range []coherence.NamedMap[string, int32]{cache, same, other} {
			// A separate key registration provides a barrier after all ACKs.
			marker := coherence.NewMapListener[string, int32]()
			for {
				err = m.AddKeyListener(ctx, marker, "barrier")
				if !errors.Is(err, coherence.ErrListenerUnavailable) || time.Now().After(deadline) {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = m.RemoveKeyListener(ctx, marker, "barrier"); err != nil {
				t.Fatal(err)
			}
		}
		if delta := relay.opened.Load() - before; delta != streams {
			t.Fatalf("opened %d replacement streams, expected %d", delta, streams)
		}
		read(lost)
		expected(lost + 1)
	}
	expected(91)
	for i, ch := range received {
		if len(ch) != 0 {
			t.Fatalf("listener %d had extra events", i)
		}
	}
	first.Close()
	second.Close()
	for _, writer := range writers {
		if err = writer.Destroy(ctx); err != nil {
			t.Fatal(err)
		}
	}
}
