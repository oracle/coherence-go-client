/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	p "github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type compositeReplyClient struct {
	pb.NamedCacheServiceClient
	value []byte
}

func (c *compositeReplyClient) Invoke(context.Context, *pb.InvokeRequest, ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	return wrapperspb.Bytes(c.value), nil
}
func (c *compositeReplyClient) InvokeAll(_ context.Context, r *pb.InvokeAllRequest, _ ...grpc.CallOption) (pb.NamedCacheService_InvokeAllClient, error) {
	return &compositeReplyRows{row: &pb.Entry{Key: r.Keys[0], Value: c.value}}, nil
}

type compositeReplyRows struct {
	pb.NamedCacheService_InvokeAllClient
	row *pb.Entry
}

func (r *compositeReplyRows) Recv() (*pb.Entry, error) {
	if r.row == nil {
		return nil, io.EOF
	}
	row := r.row
	r.row = nil
	return row, nil
}

func TestProcessorResults(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		for _, format := range []string{"json", "pof"} {
			t.Run(protocol+"/"+format, func(t *testing.T) { checkCompositeReplies(t, protocol, format) })
		}
	}
}
func checkCompositeReplies(t *testing.T, protocol, format string) {
	s, calls := scriptedSession(t, protocol, false, nil, WithFormat(format))
	if format == "pof" {
		s.pofCodec = pof.NewCodec(nil)
	}
	m, err := GetNamedMap[string, int32](s, "results")
	if err != nil {
		t.Fatal(err)
	}
	key, err := m.getBaseClient().keySerializer.Serialize("a")
	if err != nil {
		t.Fatal(err)
	}
	fake := &compositeReplyClient{NamedCacheServiceClient: m.getBaseClient().client}
	if protocol == "v0" {
		m.getBaseClient().client = fake
	}
	frame := func(js string, wire ...byte) []byte {
		if format == "json" {
			return []byte("\x15" + js)
		}
		return append([]byte{0x15}, wire...)
	}
	pair := p.Nop().AndThen(p.Nop())
	nested := p.Nop().AndThen(pair)
	optional := pair.When(filters.Never())
	null := frame("null", 0x64)
	short := frame("[true]", 0x57, 1, 0x61)
	for _, tc := range []struct {
		name  string
		op    p.Processor
		reply []byte
		valid bool
	}{
		{"short", pair, short, false},
		{"extra", pair, frame("[true,true,true]", 0x57, 3, 0x61, 0x61, 0x61), false},
		{"scalar", pair, frame("1", 0x6a), false},
		{"null", pair, null, false},
		{"missing value", pair, nil, false},
		{"priority", p.Priority(0, 0, 0, pair), short, false},
		{"nested", nested, frame("[true,[true]]", 0x57, 2, 0x61, 0x57, 1, 0x61), false},
		{"conditional present", optional, short, false},
		{"conditional null", optional, null, true},
		{"conditional omitted", optional, nil, true},
		{"nullable child", p.Nop().AndThen(p.ConditionalRemove(filters.Always())), frame("[true,null]", 0x57, 2, 0x61, 0x64), true},
		{"skipped child", p.Nop().AndThen(optional), frame("[true,null]", 0x57, 2, 0x61, 0x64), true},
		{"nested valid", nested, frame("[true,[true,true]]", 0x57, 2, 0x61, 0x57, 2, 0x61, 0x61), true},
		{"reuse", pair, frame("[true,true]", 0x57, 2, 0x61, 0x61), true},
	} {
		for _, bulk := range []bool{false, true} {
			fake.value = tc.reply
			var delivered bool
			done := runListenerOp(func() error {
				if !bulk {
					v, e := Invoke[string, int32, any](t.Context(), m, "a", tc.op)
					delivered = v != nil
					return e
				}
				for r := range InvokeAllKeys[string, int32, any](t.Context(), m, []string{"a"}, tc.op) {
					if r.Err != nil {
						return r.Err
					}
					delivered = true
				}
				return nil
			})
			if protocol == "v1" {
				call := receiveListener(t, calls)
				if e := call.row(key, tc.reply); e != nil {
					t.Fatal(e)
				}
				call.send(t, "ack")
			}
			e := receiveListener(t, done)
			if (e == nil) != tc.valid || (!tc.valid && delivered) || (tc.valid && bulk && !delivered) {
				t.Errorf("%s bulk=%t delivered=%t err=%v", tc.name, bulk, delivered, e)
			}
		}
	}
	if protocol == "v1" {
		checkNoPendingRequests(t, s)
	}
}

func TestProcessorResultDestinations(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil, WithFormat("pof"))
	s.pofCodec = pof.NewCodec(nil)
	chain := p.Nop().AndThen(p.Nop())
	op, err := s.serializeProcessor(chain)
	if err != nil {
		t.Fatal(err)
	}
	decode := invocationDecoder[pof.RawValue](s, op)
	for _, data := range [][]byte{
		{0x15, 0x57, 1, 0x61},             // short object array
		{0x15, 0x55, 2, 0x61, 0x61},       // list of the right length
		{0x15, 0x57, 2, 0x61, 0x61, 0x61}, // trailing value
	} {
		if v, err := decode(data); err == nil || v != nil {
			t.Fatalf("invalid raw result %x: %v %v", data, v, err)
		}
	}
	data := []byte{0x15, 0x57, 2, 0x61, 0x61}
	v, err := decode(data)
	if err != nil || v == nil || !bytes.Equal(v.Bytes(), data) {
		t.Fatalf("%v %v", v, err)
	}

	js, _ := scriptedSession(t, "v0", false, nil, WithFormat("json"))
	op, err = js.serializeProcessor(chain)
	if err != nil {
		t.Fatal(err)
	}
	typed := invocationDecoder[[2]bool](js, op)
	// encoding/json alone would pad one reply and truncate the other.
	for _, reply := range []string{"[true]", "[true,false,true]"} {
		if v, err := typed([]byte("\x15" + reply)); err == nil || v != nil {
			t.Fatalf("invalid typed result %s: %v %v", reply, v, err)
		}
	}
}

func TestProcessorResultPrefix(t *testing.T) {
	s, calls := newListenerSession(t, "v1", false)
	m, err := GetNamedMap[string, int32](s, "prefix")
	if err != nil {
		t.Fatal(err)
	}
	chain := p.Nop().AndThen(p.Nop())
	rows := InvokeAllKeys[string, int32, any](t.Context(), m, []string{"a", "b"}, chain)
	call := receiveListener(t, calls)
	for i, k := range []string{"a", "b"} {
		key, err := m.getBaseClient().keySerializer.Serialize(k)
		if err != nil {
			t.Fatal(err)
		}
		if err = call.row(key, []byte([]string{"\x15[true,true]", "\x15[true]"}[i])); err != nil {
			t.Fatal(err)
		}
	}
	call.send(t, "ack")
	if r := receiveListener(t, rows); r == nil || r.Err != nil || r.Key != "a" {
		t.Fatal(r)
	}
	if r := receiveListener(t, rows); r == nil || r.Err == nil {
		t.Fatal(r)
	}
	if _, ok := <-rows; ok {
		t.Fatal("extra row")
	}
	checkNoPendingRequests(t, s)
}
