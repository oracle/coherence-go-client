/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type operationOperandClient struct {
	pb.NamedCacheServiceClient
	calls int
	agent []byte
}

func (c *operationOperandClient) Invoke(_ context.Context, request *pb.InvokeRequest, _ ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	c.calls++
	c.agent = request.Processor
	return wrapperspb.Bytes([]byte("\x15null")), nil
}

func (c *operationOperandClient) InvokeAll(context.Context, *pb.InvokeAllRequest, ...grpc.CallOption) (pb.NamedCacheService_InvokeAllClient, error) {
	c.calls++
	return nil, errors.New("unexpected operation dispatch")
}

func TestFinalJSONOperationStopsDispatch(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := scriptedSession(t, protocol, false, nil)
			var m NamedMap[int, string]
			done := runListenerOp(func() error {
				var err error
				m, err = GetNamedMap[int, string](s, "operation-inputs", WithNearCache(&NearCacheOptions{HighUnits: 4, InvalidationStrategy: ListenAllInvalidate}))
				return err
			})
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
			bc := m.getBaseClient()
			bc.nearCache.Put(0, "resident")
			trap := new(operationOperandClient)
			if protocol == "v0" {
				bc.client = trap
			}
			for _, raw := range []string{
				`{"@class":"processor.NumberIncrementor","increment":null}`,
				`{"@class":"processor.NumberMultiplier","multiplier":false}`,
				`{"@class":"processor.NumberIncrementor","increment":1,"manipulator":{"@class":"extractor.UniversalUpdater","name":"score"}}`,
				`{"@class":"processor.NumberMultiplier","multiplier":0,"manipulator":{"@class":"extractor.CompositeUpdater","extractor":null,"updater":{"@class":"extractor.UniversalUpdater","name":"score"}}}`,
				`{"@class":"processor.UpdaterProcessor","updater":{"@class":"extractor.IdentityExtractor"},"value":null}`,
				`{"@class":"processor.UpdaterProcessor","updater":{"@class":"extractor.CompositeUpdater","extractor":{"@class":"extractor.IdentityExtractor"},"updater":{"@class":"extractor.UniversalUpdater","name":""}},"value":0}`,
				`{"@class":"processor.MethodInvocationProcessor","args":[null]}`,
				`{"@class":"processor.MethodInvocationProcessor","methodName":"apply","args":false}`,
			} {
				if !json.Valid([]byte(raw)) {
					t.Fatalf("malformed test JSON: %s", raw)
				}
				encodings := 0
				custom := wireWrite{Processor: processors.Nop(), data: raw, calls: &encodings}
				proc := processors.Priority(0, 0, 0, processors.Nop().AndThen(custom).When(filters.Always()))
				for _, operation := range []func() error{
					func() error { _, err := Invoke[int, string, any](t.Context(), m, 0, proc); return err },
					func() error { return InvokeAllKeysBlind(t.Context(), m, []int{0}, proc) },
					func() error { return InvokeAllFilterBlind(t.Context(), m, filters.Always(), proc) },
				} {
					before := encodings
					done := runListenerOp(operation)
					select {
					case err := <-done:
						if err == nil || encodings != before+1 || trap.calls != 0 {
							t.Fatalf("accepted %s, encodings %d, dispatches %d: %v", raw, encodings-before, trap.calls, err)
						}
					case call := <-calls:
						call.send(t, "reject")
						_ = receiveListener(t, done)
						t.Fatalf("dispatched invalid operation: %s", raw)
					case <-time.After(3 * time.Second):
						t.Fatal("operand validation did not complete")
					}
					if value := bc.nearCache.Get(0); value == nil || *value != "resident" {
						t.Fatalf("rejected operation invalidated resident: %s", raw)
					}
				}
				// An empty outer key selection remains a local no-op. It does
				// not encode a processor or run any of its composite siblings.
				before := encodings
				if err := InvokeAllKeysBlind(t.Context(), m, []int{}, proc); err != nil || encodings != before || trap.calls != 0 || bc.nearCache.Get(0) == nil {
					t.Fatalf("empty selection changed: encodings %d, dispatches %d: %v", encodings-before, trap.calls, err)
				}
			}
			checkValidJSONOperationDispatch(t, m, protocol, trap, calls)
		})
	}
}

func checkValidJSONOperationDispatch(t *testing.T, m NamedMap[int, string], protocol string, peer *operationOperandClient, calls <-chan listenerCall) {
	t.Helper()
	for _, raw := range []string{
		`{"@class":"processor.NumberIncrementor","increment":0,"manipulator":null}`,
		`{"@class":"processor.NumberMultiplier","multiplier":{"@class":"math.BigDec","value":"0.00"}}`,
		`{"@class":"processor.NumberIncrementor","increment":{"@class":"math.BigInteger","value":"9007199254740993"}}`,
		`{"@class":"processor.NumberIncrementor","increment":{"@class":"example.Number","value":null,"extractor":null}}`,
		`{"@class":"processor.UpdaterProcessor","updater":null,"value":null}`,
		`{"@class":"processor.UpdaterProcessor"}`,
		`{"@class":"processor.MethodInvocationProcessor","methodName":"apply","args":null}`,
		`{"@class":"processor.MethodInvocationProcessor","methodName":"apply","args":[null,0,false,{"@class":"processor.NumberIncrementor","increment":null}]}`,
	} {
		encodings := 0
		custom := wireWrite{Processor: processors.Nop(), data: raw, calls: &encodings}
		done := runListenerOp(func() error { _, err := Invoke[int, string, any](t.Context(), m, 0, custom); return err })
		var sent []byte
		if protocol == "v1" {
			call := receiveListener(t, calls)
			var request pb1.ExecuteRequest
			if err := call.payload.UnmarshalTo(&request); err != nil || call.request != pb1.NamedCacheRequestType_Invoke {
				t.Fatalf("unexpected request %s: %v", call.request, err)
			}
			sent = request.Agent
			if err := call.row([]byte("\x150"), []byte("\x15null")); err != nil {
				t.Fatal(err)
			}
			call.send(t, "ack")
		}
		requireListenerSuccess(t, done)
		if protocol == "v0" {
			sent = peer.agent
		}
		if encodings != 1 || !bytes.Equal(sent, []byte("\x15"+raw)) {
			t.Fatalf("encodings %d, sent %s, expected %s", encodings, sent, raw)
		}
	}
}

func TestJSONOperationFactoryDefaults(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil)
	for _, proc := range []processors.Processor{
		processors.Increment("", 0), processors.Multiply("", 0), processors.Increment("child.score", 1, true),
		processors.MultiplyLiteral("child.score", 0), processors.Update[any]("child.score", nil),
		processors.IncrementWith(processors.PropertyManipulator{Name: "Child.Score"}, 0),
		processors.MultiplyWith(processors.PropertyManipulator{Name: "Score", UseIsPrefix: true}, 2),
		processors.InvokeAccessor("toString"), processors.InvokeMutator("set", nil, 0, false),
		processors.ConditionalPut[any](filters.Always(), nil),
	} {
		if _, err := s.serializeProcessor(proc); err != nil {
			t.Errorf("factory %T: %v", proc, err)
		}
	}
}
