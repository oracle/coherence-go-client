/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The first page fails midway. The next operation sees an empty page
// carrying a continuation cookie, followed by a present null value.
func (p *restartProxy) page(cookie []byte) ([]byte, [][]byte, error) {
	switch p.pages.Add(1) {
	case 1:
		valid := updateFor("pof").NewValue
		return nil, [][]byte{valid, {0x15, 0x42}, valid, valid, valid, valid}, nil
	case 2:
		return []byte("next"), nil, nil
	case 3:
		if bytes.Equal(cookie, []byte("next")) {
			return nil, [][]byte{{0x15, 0x64}}, nil
		}
	}
	return nil, nil, errors.New("wrong continuation cookie")
}

func (p *restartProxy) NextKeySetPage(req *v0.PageRequest, _ v0.NamedCacheService_NextKeySetPageServer) error {
	if req.Format != "pof" || req.Scope != "pof" {
		return errors.New("wrong key page format")
	}
	return errors.New("page rejected")
}

func (p *restartProxy) NextEntrySetPage(req *v0.PageRequest, stream v0.NamedCacheService_NextEntrySetPageServer) error {
	if req.Format != "pof" || req.Scope != "pof" {
		return errors.New("wrong entry page format")
	}
	cookie, values, err := p.page(req.Cookie)
	if err != nil {
		return err
	}
	if err = stream.Send(&v0.EntryResult{Cookie: cookie}); err != nil {
		return err
	}
	for _, value := range values {
		if err = stream.Send(&v0.EntryResult{Key: updateFor("pof").Key, Value: value}); err != nil {
			return err
		}
	}
	return nil
}

func (p *restartProxy) sendPage(stream v1.ProxyService_SubChannelServer, id int64, op *v1.NamedCacheRequest) error {
	request := &wrapperspb.BytesValue{}
	if err := op.Message.UnmarshalTo(request); err != nil {
		return err
	}
	cookie, values, err := p.page(request.Value)
	if err != nil {
		return err
	}
	msg, err := anypb.New(wrapperspb.Bytes(cookie))
	if err != nil {
		return err
	}
	if err = sendCacheResponse(stream, id, &v1.NamedCacheResponse{CacheId: op.GetCacheId(), Message: msg}); err != nil {
		return err
	}
	for _, value := range values {
		data, err := anypb.New(&v1.BinaryKeyAndValue{Key: updateFor("pof").Key, Value: value})
		if err != nil {
			return err
		}
		if err = sendCacheResponse(stream, id, &v1.NamedCacheResponse{CacheId: op.GetCacheId(), Message: data}); err != nil {
			return err
		}
	}
	return nil
}

func TestPageRecovery(t *testing.T) {
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprintf("v%d", protocol), func(t *testing.T) {
			address, _, _ := startProxy(t, "127.0.0.1:0", protocol, 0)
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
			select {
			case k := <-m.KeySet(ctx):
				if k == nil || k.Err == nil || !strings.Contains(k.Err.Error(), "page rejected") {
					t.Fatalf("lost page error: %+v", k)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case v := <-m.Values(ctx):
				if v == nil || v.Err == nil || !strings.Contains(v.Err.Error(), "truncated") {
					t.Fatalf("lost decode error: %+v", v)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case v := <-m.Values(ctx):
				if v == nil || v.Err != nil || !v.IsValueEmpty {
					t.Fatalf("expected null on subsequent page: %+v", v)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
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
