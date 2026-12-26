/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package main

import (
	"fmt"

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
	if req, ok := v.(*pb.ProxyRequest); ok {
		if init := req.GetInit(); init != nil {
			fmt.Printf("protocol=%s v%d format=%s scope=%q\n", init.Protocol, init.ProtocolVersion, init.Format, init.Scope)
		}
		trace("request", req.GetMessage())
	}
	return t.CodecV2.Marshal(v)
}

func (t wireTrace) Unmarshal(data mem.BufferSlice, v any) error {
	if err := t.CodecV2.Unmarshal(data, v); err != nil {
		return err
	}
	if res, ok := v.(*pb.ProxyResponse); ok {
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
