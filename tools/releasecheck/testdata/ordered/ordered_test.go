/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

// Public consumer for a verified CacheService 3 proxy with java-* and
// pof-* cache mappings. Use a fresh suffix on an isolated deployment.
package ordered_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	c "github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

type reader = c.OrderedPages[string, string]
type cache = c.NamedCache[string, string]

func TestOrdered(t *testing.T) {
	address, suffix := os.Getenv("ORDERED_ADDRESS"), os.Getenv("ORDERED_SUFFIX")
	if address == "" || suffix == "" {
		t.Fatal("set ORDERED_ADDRESS and a unique ORDERED_SUFFIX")
	}
	for _, format := range []string{"json", "pof"} {
		for _, store := range []string{"java", "pof"} {
			t.Run(format+"-"+store, func(t *testing.T) {
				t.Parallel()
				exercise(t, address, format, store+"-"+suffix+"-"+format)
			})
		}
	}
}

func exercise(t *testing.T, address, format, name string) {
	ctx := t.Context()
	opts := []func(*c.SessionOptions){c.WithAddress(address), c.WithFormat(format), c.WithPlainText(), c.WithRequestTimeout(12 * time.Second)}
	writer := must(c.NewSession(ctx, opts...))
	defer writer.Close()
	w := must(c.GetNamedCache[string, any](writer, name))
	gate := make(chan struct{}, 1)
	s := must(c.NewSession(ctx, opts...))
	defer s.Close()
	if disclosure := os.Getenv("ORDERED_REFUSAL"); disclosure != "" {
		// This fixture maps off-* to a service with no storage owners.
		// Check the server diagnostic here only. Client behavior is identical.
		off := must(c.GetNamedCache[string, string](s, "off-"+name))
		query := must(c.NewOrderedPages(off, nil, c.OrderedPageOptions{Target: c.OrderByKey, PageSize: 1}))
		rows, err := query.Next(ctx)
		off.Release()
		want := "ordered query pages require available storage owners"
		if disclosure == "masked" {
			want = "internal gRPC request failed"
		}
		if len(rows) != 0 || err == nil || !strings.Contains(err.Error(), want) || errors.Is(err, c.ErrUnsupportedOperation) {
			t.Fatalf("owner refusal: got %v, want %s", err, want)
		}
		t.Logf("owner refusal on safe proxy: %v", err)
	}
	get := func() cache { return must(c.GetNamedCache[string, string](s, name)) }
	m := get()
	data := map[string]any{"z": "last", "a": "first", "b": "first", "n": nil, "c": "omit"}
	for k, v := range data {
		must(w.Put(ctx, k, v))
	}
	for _, tc := range []struct {
		target    c.OrderTarget
		asc, desc string
	}{
		{c.OrderByKey, "abnz", "znba"}, {c.OrderByValue, "nabz", "zabn"}, {c.OrderByEntry, "nabz", "zabn"},
	} {
		var order []c.QueryOrder
		if tc.target == c.OrderByEntry {
			order = []c.QueryOrder{c.OrderBy(extractors.By(extractors.Identity[string]()))}
		}
		for desc, want := range map[bool]string{false: tc.asc, true: tc.desc} {
			q := must(c.NewOrderedPages(m, filters.NotEqual(extractors.Identity[string](), "omit"), c.OrderedPageOptions{Target: tc.target, Descending: desc, PageSize: 2}, order...))
			var keys string
			for rows := must(q.Next(ctx)); len(rows) > 0; rows = must(q.Next(ctx)) {
				if len(rows) != 2 {
					t.Fatal("unexpected page size", len(rows))
				}
				for _, r := range rows {
					if r.Value == nil && r.Key != "n" || r.Value != nil && *r.Value != data[r.Key] {
						t.Fatal("value mismatch", r.Key)
					}
					keys += r.Key
				}
			}
			if keys != want {
				t.Fatalf("target %d: got %q want %q", tc.target, keys, want)
			}
		}
	}
	one := c.OrderedPageOptions{Target: c.OrderByKey, PageSize: 1}
	open := func() *reader { return must(c.NewOrderedPages(m, nil, one)) }
	key := func(rows []c.Entry[string, *string]) string {
		if len(rows) != 1 {
			t.Fatalf("expected one row, got %d", len(rows))
		}
		return rows[0].Key
	}
	if rows := must(must(c.NewOrderedPages(m, filters.Never(), one)).Next(ctx)); len(rows) != 0 {
		t.Fatal("expected empty page")
	}
	q := open()
	if key(must(q.Next(ctx))) != "a" {
		t.Fatal("first page")
	}
	must(w.Remove(ctx, "a"))
	if key(must(q.Replay(ctx))) != "a" || key(must(q.Next(ctx))) != "b" || key(must(q.Replay(ctx))) != "b" {
		t.Fatal("replay or deleted anchor")
	}
	if err := q.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if rows := must(q.Next(ctx)); len(rows) != 0 {
		t.Fatal("closed cursor advanced")
	}
	q = open()
	must(q.Next(ctx))
	if err := m.Truncate(ctx); err != nil {
		t.Fatal(err)
	}
	reject(t, q)
	for _, k := range []string{"a", "b", "c", "d", "e", "f"} {
		must(w.Put(ctx, k, strings.Repeat("x", 120)))
	}
	q = must(c.NewOrderedPages(m, nil, c.OrderedPageOptions{Target: c.OrderByKey, PageSize: 5, ByteLimit: 256}))
	for _, k := range "abcdef" {
		if key(must(q.Next(ctx))) != string(k) {
			t.Fatal("byte cut")
		}
	}
	if len(must(q.Next(ctx))) != 0 {
		t.Fatal("extra page")
	}
	q = must(c.NewOrderedPages(m, filters.InKeySet(filters.Always(), "f", "d"), one))
	if key(must(q.Next(ctx))) != "d" || key(must(q.Next(ctx))) != "f" || len(must(q.Next(ctx))) != 0 {
		t.Fatal("wrong subset")
	}
	must(w.Put(ctx, "a", strings.Repeat("x", 512)))
	reject(t, must(c.NewOrderedPages(m, nil, c.OrderedPageOptions{Target: c.OrderByKey, PageSize: 1, ByteLimit: 256})))
	q = open()
	must(q.Next(ctx))
	m.Release()
	m = get()
	reject(t, q)
	q = open()
	must(q.Next(ctx))
	if err := m.Destroy(ctx); err != nil {
		t.Fatal(err)
	}
	m = get()
	must(m.Put(ctx, "a", "new"))
	must(m.Put(ctx, "b", "other"))
	reject(t, q)
	if got := must(m.Get(ctx, "a")); got == nil || *got != "new" {
		t.Fatal("reincarnation")
	}
	held := must(c.NewSession(ctx, append(opts, c.WithStreamInterceptors(holdPage(gate)))...))
	defer held.Close()
	h := must(c.GetNamedCache[string, string](held, name))
	blocked := must(c.NewOrderedPages(h, nil, one))
	call, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		rows, err := blocked.Next(call)
		if len(rows) > 0 {
			err = errors.New("provisional data escaped")
		}
		done <- err
	}()
	select {
	case <-gate:
	case <-call.Done():
		t.Fatal("no page before cancellation")
	}
	if must(m.Size(ctx)) != 2 {
		t.Fatal("independent read")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation", err)
	}
	if must(h.Size(ctx)) != 2 {
		t.Fatal("ordinary cache disabled")
	}
	t.Log("verified filtered key/value/entry, ties, null, replay, byte limits, release, truncate, reincarnation and withheld page cancellation")
	if os.Getenv("ORDERED_EXPIRY") == "1" {
		q = open()
		must(q.Next(ctx))
		time.Sleep(122 * time.Second)
		if rows, err := q.Next(ctx); len(rows) != 0 || err == nil || !strings.Contains(err.Error(), "ordered query failed:") {
			t.Fatalf("expected server expiry, got %v %v", rows, err)
		}
		if must(m.Size(ctx)) != 2 {
			t.Fatal("cache after expiry")
		}
		t.Log("server refused expired continuation")
	}
}

func reject(t *testing.T, q *reader) {
	t.Helper()
	if rows, err := q.Next(t.Context()); len(rows) > 0 || err == nil {
		t.Fatal("expected rejection", rows, err)
	}
}

// Pause a real reply between its successful receive and its delivery to
// the cursor. No other request on this session is intercepted.
type withheld struct {
	grpc.ClientStream
	gate chan<- struct{}
}

func holdPage(gate chan<- struct{}) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, next grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		stream, err := next(ctx, desc, cc, method, opts...)
		if err != nil {
			return nil, err
		}
		return &withheld{stream, gate}, nil
	}
}

func (s *withheld) RecvMsg(msg any) error {
	if err := s.ClientStream.RecvMsg(msg); err != nil {
		return err
	}
	if frame, ok := msg.(*pb.ProxyResponse); ok && frame.GetMessage() != nil {
		var response pb.NamedCacheResponse
		if frame.GetMessage().UnmarshalTo(&response) == nil && response.Message.MessageIs(&pb.QueryPageResponse{}) {
			s.gate <- struct{}{}
			<-s.Context().Done()
			return s.Context().Err()
		}
	}
	return nil
}
