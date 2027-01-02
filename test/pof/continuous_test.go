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
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type continuousProbe struct {
	pb.UnimplementedProxyServiceServer
	selected atomic.Int32
	calls    chan continuousCall
}

type continuousCall struct {
	viewCall
	request *pb.ContinuousAggregationRequest
}

func (p *continuousProbe) SubChannel(stream pb.ProxyService_SubChannelServer) error {
	var cacheID int32
	for {
		msg, err := stream.Recv()
		if err != nil {
			return err
		}
		if init := msg.GetInit(); init != nil {
			if init.Protocol != "CacheService" || init.SupportedProtocolVersion != 1 || init.Format != "json" || (init.ProtocolVersion != 1 && init.ProtocolVersion != 2) {
				return fmt.Errorf("unexpected negotiation %v", init)
			}
			version := int32(1)
			cacheID = 11
			if init.ProtocolVersion == 2 {
				version = p.selected.Load()
				cacheID = 42
			}
			if err = stream.Send(&pb.ProxyResponse{Id: msg.Id, Response: &pb.ProxyResponse_Init{Init: &pb.InitResponse{ProtocolVersion: version}}}); err != nil {
				return err
			}
			continue
		}
		op := &pb.NamedCacheRequest{}
		if err = msg.GetMessage().UnmarshalTo(op); err != nil {
			return err
		}
		c := viewCall{stream: stream, id: msg.Id}
		if op.Type == pb.NamedCacheRequestType_EnsureCache {
			if err = sendCacheResponse(stream, msg.Id, &pb.NamedCacheResponse{CacheId: cacheID}); err != nil {
				return err
			}
			if err = c.complete(); err != nil {
				return err
			}
			continue
		}
		if op.GetCacheId() != cacheID {
			return fmt.Errorf("wrong cache ID %d", op.GetCacheId())
		}
		if cacheID == 11 && op.Type == pb.NamedCacheRequestType_Size {
			n, _ := anypb.New(wrapperspb.Int32(8))
			if err = sendCacheResponse(stream, msg.Id, &pb.NamedCacheResponse{CacheId: cacheID, Message: n}); err != nil {
				return err
			}
			if err = c.complete(); err != nil {
				return err
			}
			continue
		}
		if cacheID != 42 || op.Type != pb.NamedCacheRequestType_ContinuousAggregation {
			return fmt.Errorf("unexpected operation %v", op.Type)
		}
		def := &pb.ContinuousAggregationRequest{}
		if err = op.GetMessage().UnmarshalTo(def); err != nil {
			return err
		}
		select {
		case p.calls <- continuousCall{viewCall: c, request: def}:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func TestContinuousAggregationTerminal(t *testing.T) {
	g := gomega.NewWithT(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	server := grpc.NewServer()
	p := &continuousProbe{calls: make(chan continuousCall, 2)}
	pb.RegisterProxyServiceServer(server, p)
	go func() { _ = server.Serve(l) }()
	defer server.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	s, err := coherence.NewSession(ctx, coherence.WithAddress(l.Addr().String()), coherence.WithPlainText())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	defer s.Close()
	m, err := coherence.GetNamedMap[string, int32](s, "scores")
	g.Expect(err).NotTo(gomega.HaveOccurred())
	_, err = coherence.NewContinuousAggregation(m, filters.Always(), aggregators.QueryRecorder("EXPLAIN"))
	g.Expect(err).To(gomega.HaveOccurred())
	_, err = coherence.NewContinuousAggregation(m, filters.Always(), aggregators.LongSum(extractors.Identity[int32]()))
	g.Expect(err).To(gomega.HaveOccurred()) // No new JSON alias requirement.
	operand := []int32{12, 13}
	definition, err := coherence.NewContinuousAggregation(m, filters.In(extractors.Identity[int32](), operand), aggregators.Count())
	g.Expect(err).NotTo(gomega.HaveOccurred())
	operand[0] = 999
	p.selected.Store(1)
	g.Expect(definition.Register(ctx)).To(gomega.MatchError(coherence.ErrContinuousAggregationUnsupported))
	g.Expect(m.Size(ctx)).To(gomega.Equal(8))
	p.selected.Store(2)
	stopped, stop := context.WithCancel(ctx)
	stop()
	g.Expect(definition.Register(stopped)).To(gomega.MatchError(context.Canceled))
	first := func(t *testing.T, op pb.ContinuousAggregationRequest_Operation) continuousCall {
		t.Helper()
		g := gomega.NewWithT(t)
		select {
		case c := <-p.calls:
			g.Expect(c.request.Operation).To(gomega.Equal(op))
			g.Expect(bytes.Contains(c.request.Filter, []byte("12,13"))).To(gomega.BeTrue())
			g.Expect(bytes.Contains(c.request.Aggregator, []byte("Count"))).To(gomega.BeTrue())
			return c
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return continuousCall{}
	}
	done := make(chan error, 1)
	go func() { done <- definition.Register(ctx) }()
	failed := first(t, pb.ContinuousAggregationRequest_Register)
	failed.reject(t)
	g.Expect(<-done).To(gomega.MatchError(gomega.ContainSubstring("rejected")))
	go func() { done <- definition.Register(ctx) }()
	reg := first(t, pb.ContinuousAggregationRequest_Register)
	// A different stream can use the same numeric ID as the ordinary cache.
	g.Expect(sendCacheResponse(reg.stream, 0, &pb.NamedCacheResponse{CacheId: 11, Type: pb.ResponseType_Destroyed})).To(gomega.Succeed())
	reg.ack(t)
	g.Expect(<-done).To(gomega.Succeed())
	for _, mode := range []string{"member rejection", "missing", "wrong ID", "duplicate", "wrong type", "canceled", "success"} {
		t.Run(mode, func(t *testing.T) {
			child, stop := context.WithCancel(ctx)
			defer stop()
			var value *int64
			go func() { var e error; value, e = definition.Query(child); done <- e }()
			call := first(t, pb.ContinuousAggregationRequest_Query)
			send := func() {
				t.Helper()
				data, _ := anypb.New(wrapperspb.Bytes([]byte("\x157")))
				id := int32(42)
				if mode == "success" {
					id = 0
				}
				if mode == "wrong ID" {
					id = 43
				}
				if mode == "wrong type" {
					data, _ = anypb.New(wrapperspb.Int32(7))
				}
				if e := sendCacheResponse(call.stream, call.id, &pb.NamedCacheResponse{CacheId: id, Message: data}); e != nil {
					t.Fatal(e)
				}
			}
			if mode != "missing" {
				send()
			}
			switch mode {
			case "member rejection":
				call.reject(t)
			case "duplicate":
				send()
			case "wrong type", "wrong ID":
			case "canceled":
				stop()
			default:
				call.ack(t)
			}
			e := <-done
			if mode == "success" {
				if e != nil || value == nil || *value != 7 {
					t.Fatal(value, e)
				}
			} else if e == nil || value != nil {
				t.Fatal("expected terminal failure", value, e)
			}
			if mode == "canceled" && !errors.Is(e, context.Canceled) {
				t.Fatal(e)
			}
		})
	}
	go func() { done <- definition.Remove(ctx) }()
	remove := first(t, pb.ContinuousAggregationRequest_Remove)
	remove.ack(t)
	g.Expect(<-done).To(gomega.Succeed())
	g.Expect(m.Size(ctx)).To(gomega.Equal(8))
	g.Expect(s.GetProtocolVersion()).To(gomega.Equal(int32(1)))
}
