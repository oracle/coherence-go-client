/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

var errPageRejected = errors.New("page rejected")
var errPagePending = errors.New("keep request open")

type scriptedPage struct {
	cookie, next     string
	rows, badValue   int
	null             bool
	noHeader, reject bool
	pending          chan struct{}
}

// Send the same page shape on each protocol. A pending v0 call waits for
// transport cancellation. The multiplexed v1 stream can process other IDs.
func (p *restartProxy) page(cancelled <-chan struct{}, cookie []byte, send func(*v0.EntryResult) error) error {
	var plan scriptedPage
	select {
	case plan = <-p.pages:
	default:
		return errors.New("unexpected page request")
	}
	if string(cookie) != plan.cookie {
		return fmt.Errorf("got cookie %q, want %q", cookie, plan.cookie)
	}
	if plan.pending != nil {
		defer func() {
			if cancelled != nil {
				<-cancelled
			}
			close(plan.pending)
		}()
	}
	if !plan.noHeader {
		if err := send(&v0.EntryResult{Cookie: []byte(plan.next)}); err != nil {
			return err
		}
	}
	for i := 1; i <= plan.rows; i++ {
		event := updateFor("pof")
		if plan.null {
			event.NewValue = []byte{0x15, 0x64}
		}
		if i == plan.badValue {
			event.NewValue = []byte{0x15, 0x42}
		}
		if err := send(&v0.EntryResult{Key: event.Key, Value: event.NewValue}); err != nil {
			return err
		}
	}
	if plan.pending != nil {
		return errPagePending
	}
	if plan.reject {
		return errPageRejected
	}
	return nil
}

func (p *restartProxy) NextKeySetPage(req *v0.PageRequest, stream v0.NamedCacheService_NextKeySetPageServer) error {
	if req.Format != "pof" || req.Scope != "pof" {
		return errors.New("wrong key page format")
	}
	return p.page(stream.Context().Done(), req.Cookie, func(row *v0.EntryResult) error {
		if row.Key == nil {
			return stream.Send(wrapperspb.Bytes(row.Cookie))
		}
		return stream.Send(wrapperspb.Bytes(row.Key))
	})
}

func (p *restartProxy) NextEntrySetPage(req *v0.PageRequest, stream v0.NamedCacheService_NextEntrySetPageServer) error {
	if req.Format != "pof" || req.Scope != "pof" {
		return errors.New("wrong entry page format")
	}
	return p.page(stream.Context().Done(), req.Cookie, stream.Send)
}

func (p *restartProxy) sendPage(stream v1.ProxyService_SubChannelServer, id int64, op *v1.NamedCacheRequest) error {
	request := &wrapperspb.BytesValue{}
	if err := op.Message.UnmarshalTo(request); err != nil {
		return err
	}
	return p.page(nil, request.Value, func(row *v0.EntryResult) error {
		var msg proto.Message
		switch {
		case row.Key == nil:
			msg = wrapperspb.Bytes(row.Cookie)
		case op.Type == v1.NamedCacheRequestType_PageOfKeys:
			msg = wrapperspb.Bytes(row.Key)
		default:
			msg = &v1.BinaryKeyAndValue{Key: row.Key, Value: row.Value}
		}
		data, err := anypb.New(msg)
		if err != nil {
			return err
		}
		return sendCacheResponse(stream, id, &v1.NamedCacheResponse{CacheId: op.GetCacheId(), Message: data})
	})
}

func TestPageRecovery(t *testing.T) {
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprintf("v%d", protocol), func(t *testing.T) {
			address, _, p := startProxy(t, "127.0.0.1:0", protocol, 0)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			s, err := coherence.NewSession(ctx, coherence.WithAddress(address), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithScope("pof"))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			m, err := coherence.GetNamedCache[string, int64](s, "pages")
			if err != nil {
				t.Fatal(err)
			}
			checkUnsupportedStreams(t, ctx, m)
			p.pages <- scriptedPage{reject: true}
			select {
			case k := <-m.KeySet(ctx):
				if k == nil || k.Err == nil || !strings.Contains(k.Err.Error(), "page rejected") {
					t.Fatalf("lost page error: %+v", k)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			p.pages <- scriptedPage{rows: 6, badValue: 2, next: "discard"}
			values := m.Values(ctx)
			if v := <-values; v == nil || v.Err != nil || v.Value != 43 {
				t.Fatalf("lost row before decode error: %+v", v)
			}
			if v := <-values; v == nil || v.Err == nil || !strings.Contains(v.Err.Error(), "truncated") {
				t.Fatalf("lost decode error: %+v", v)
			}
			if v, ok := <-values; ok {
				t.Fatalf("unexpected result after decode error: %+v", v)
			}
			p.pages <- scriptedPage{next: "next"}
			p.pages <- scriptedPage{cookie: "next", rows: 1, null: true}
			select {
			case v := <-m.Values(ctx):
				if v == nil || v.Err != nil || !v.IsValueEmpty {
					t.Fatalf("expected null on subsequent page: %+v", v)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			t.Run("keys", func(t *testing.T) {
				exercisePages(t, ctx, p, func(c context.Context) iter.Seq2[string, error] { return coherence.PagedKeys(c, m) })
			})
			t.Run("values", func(t *testing.T) {
				exercisePages(t, ctx, p, func(c context.Context) iter.Seq2[*int64, error] { return coherence.PagedValues(c, m) })
			})
			t.Run("entries", func(t *testing.T) {
				exercisePages(t, ctx, p, func(c context.Context) iter.Seq2[coherence.Entry[string, *int64], error] {
					return coherence.PagedEntries(c, m)
				})
			})
			m.Release()
			if k := <-m.KeySet(ctx); k == nil || !errors.Is(k.Err, coherence.ErrReleased) {
				t.Fatalf("released key stream: %+v", k)
			}
			if e := <-m.EntrySet(ctx); e == nil || !errors.Is(e.Err, coherence.ErrReleased) {
				t.Fatalf("released entry stream: %+v", e)
			}
			if v := <-m.Values(ctx); v == nil || !errors.Is(v.Err, coherence.ErrReleased) {
				t.Fatalf("released value stream: %+v", v)
			}
		})
	}
}

func exercisePages[T any](t *testing.T, ctx context.Context, p *restartProxy, query func(context.Context) iter.Seq2[T, error]) {
	t.Helper()
	check := func(want int, failure string, plans ...scriptedPage) {
		t.Helper()
		for _, plan := range plans {
			p.pages <- plan
		}
		var terminal error
		count := 0
		for _, err := range query(ctx) {
			if terminal != nil {
				t.Fatal("row after terminal error")
			}
			if err != nil {
				terminal = err
				continue
			}
			count++
		}
		if count != want || len(p.pages) != 0 || (terminal == nil) != (failure == "") || (terminal != nil && !strings.Contains(terminal.Error(), failure)) {
			t.Fatalf("expected %d rows then %q, got %d rows, %v, unused pages %d", want, failure, count, terminal, len(p.pages))
		}
	}
	check(0, "", scriptedPage{})
	check(0, "missing page cookie", scriptedPage{noHeader: true})
	check(3, "", scriptedPage{rows: 1, next: "a"}, scriptedPage{cookie: "a", next: "b"}, scriptedPage{cookie: "b", rows: 2})
	check(3, "page rejected", scriptedPage{rows: 1, next: "a"}, scriptedPage{cookie: "a", rows: 2, next: "discard", reject: true})

	// Even a completed page with a continuation must not dispatch it
	// until the consumer advances past the last row.
	p.pages <- scriptedPage{rows: 1, next: "not requested"}
	_, stop := iter.Pull2(query(ctx))
	stop()
	if len(p.pages) != 1 {
		t.Fatal("iterator was not lazy")
	}
	for _, err := range query(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		break
	}
	check(1, "", scriptedPage{rows: 1})

	for _, earlyStop := range []bool{true, false} {
		pending := make(chan struct{})
		p.pages <- scriptedPage{rows: 32, next: "discard", pending: pending}
		child, cancel := context.WithCancel(ctx)
		defer cancel()
		next, stop := iter.Pull2(query(child))
		defer stop()
		if _, err, ok := next(); err != nil || !ok {
			t.Fatalf("first row: %v, %v", ok, err)
		}
		if earlyStop {
			stop()
		} else {
			cancel()
		}
		select {
		case <-pending:
		case <-ctx.Done():
			t.Fatal("request not retired")
		}
		// A new request must work before the canceled consumer returns.
		check(1, "", scriptedPage{rows: 1})
		if !earlyStop {
			if _, err, ok := next(); !ok || !errors.Is(err, context.Canceled) {
				t.Fatalf("queued row after cancellation: %v, %v", ok, err)
			}
		}
		if _, _, ok := next(); ok {
			t.Fatal("result after stop")
		}
		stop()
	}
}
