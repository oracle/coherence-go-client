/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"fmt"

	v0 "github.com/oracle/coherence-go-client/v2/proto"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// wireTrace delegates to the normal gRPC codec and inspects the actual
// request and response messages without re-serializing application values.
type wireTrace struct{ encoding.CodecV2 }

func (t wireTrace) Marshal(v any) (mem.BufferSlice, error) {
	switch req := v.(type) {
	case *v0.PutRequest:
		fmt.Printf("request key=%x value=%x\n", req.Key, req.Value)
	case *v0.GetRequest:
		fmt.Printf("request key=%x\n", req.Key)
	case *v0.PutAllRequest:
		for _, e := range req.Entry {
			fmt.Printf("request key=%x value=%x\n", e.Key, e.Value)
		}
	case *v0.GetAllRequest:
		for _, k := range req.Key {
			fmt.Printf("request key=%x\n", k)
		}
	case *pb.ProxyRequest:
		if init := req.GetInit(); init != nil {
			fmt.Printf("requested=%s v%d format=%s scope=%q\n", init.Protocol, init.ProtocolVersion, init.Format, init.Scope)
		}
		trace("request", req.GetMessage())
	}
	return t.CodecV2.Marshal(v)
}

func (t wireTrace) Unmarshal(data mem.BufferSlice, v any) error {
	if err := t.CodecV2.Unmarshal(data, v); err != nil {
		return err
	}
	switch res := v.(type) {
	case *v0.Entry:
		fmt.Printf("response key=%x value=%x\n", res.Key, res.Value)
	case *v0.OptionalValue:
		fmt.Printf("response present=%t value=%x\n", res.Present, res.Value)
	case *wrapperspb.BytesValue:
		fmt.Printf("response bytes=%x\n", res.Value)
	case *pb.ProxyResponse:
		trace("response", res.GetMessage())
	}
	return nil
}

func trace(direction string, payload *anypb.Any) {
	if payload == nil {
		return
	}
	msg, err := payload.UnmarshalNew()
	if err != nil {
		return
	}
	switch m := msg.(type) {
	case *pb.NamedCacheRequest:
		trace(direction, m.GetMessage())
	case *pb.NamedCacheResponse:
		trace(direction, m.GetMessage())
	case *pb.PutRequest:
		fmt.Printf("%s key=%x value=%x\n", direction, m.Key, m.Value)
	case *pb.PutAllRequest:
		for _, e := range m.Entries {
			fmt.Printf("%s key=%x value=%x\n", direction, e.Key, e.Value)
		}
	case *pb.CollectionOfBytesValues:
		for _, k := range m.Values {
			fmt.Printf("%s key=%x\n", direction, k)
		}
	case *pb.BinaryKeyAndValue:
		fmt.Printf("%s key=%x value=%x\n", direction, m.Key, m.Value)
	case *pb.OptionalValue:
		fmt.Printf("%s present=%t value=%x\n", direction, m.Present, m.Value)
	case *wrapperspb.BytesValue:
		fmt.Printf("%s bytes=%x\n", direction, m.Value)
	}
}
