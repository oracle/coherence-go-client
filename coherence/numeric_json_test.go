/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	e "github.com/oracle/coherence-go-client/v2/coherence/extractors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type numericJSONReplyClient struct {
	pb.NamedCacheServiceClient
	answer *wrapperspb.BytesValue
}

func (c *numericJSONReplyClient) Aggregate(context.Context, *pb.AggregateRequest, ...grpc.CallOption) (*wrapperspb.BytesValue, error) {
	return c.answer, nil
}

func numericJSONControl(name string) any {
	return map[string]any{"@class": name, "extractor": e.Identity[int64](), "parallel": false}
}

func numericJSONCall[R any](t *testing.T, protocol string, m NamedMap[string, int32], calls <-chan listenerCall,
	rpc *numericJSONReplyClient, control a.Aggregator[R], frame []byte) (*R, error) {
	t.Helper()
	rpc.answer = wrapperspb.Bytes(frame)
	var result *R
	done := runListenerOp(func() error {
		var err error
		result, err = Aggregate(t.Context(), m, control)
		return err
	})
	if protocol == "v1" {
		call := receiveListener(t, calls)
		if call.request != pb1.NamedCacheRequestType_Aggregate {
			t.Fatalf("expected Aggregate, got %s", call.request)
		}
		if err := call.row(nil, frame); err != nil {
			t.Fatal(err)
		}
		call.send(t, "ack")
	}
	err := receiveListener(t, done)
	return result, err
}

func TestPublicJSONNumericFinalAliases(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := scriptedSession(t, protocol, false, nil)
			m, err := GetNamedMap[string, int32](s, "numeric-final-aliases")
			if err != nil {
				t.Fatal(err)
			}
			rpc := &numericJSONReplyClient{}
			if protocol == "v0" {
				m.getBaseClient().client = rpc
			}
			for _, tc := range []struct {
				name, reply string
				want        any
			}{
				{"aggregator.LongSum", "2305843009213693953", int64(2305843009213693953)},
				{"aggregator.LongMin", "-9223372036854775808", int64(math.MinInt64)},
				{"util.aggregator.LongMax", "9223372036854775807", int64(math.MaxInt64)},
				{"aggregator.DoubleSum", `"Infinity"`, math.Inf(1)},
				{"aggregator.DoubleAverage", "-0.0", math.Copysign(0, -1)},
				{"aggregator.DoubleMin", `"-Infinity"`, math.Inf(-1)},
				{"util.aggregator.DoubleMax", `"NaN"`, math.NaN()},
				{"example.OpaqueNumericResult", `"Infinity"`, "Infinity"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					// The Go wrapper is custom: result typing must follow the final
					// encoded alias, without evaluating its marshaler twice.
					control := finalControl[any](t, numericJSONControl(tc.name))
					got, err := numericJSONCall(t, protocol, m, calls, rpc, control, []byte("\x15"+tc.reply))
					if err != nil || got == nil {
						t.Fatalf("result=%v err=%v", got, err)
					}
					if want, ok := tc.want.(float64); ok {
						value, isDouble := (*got).(float64)
						if !isDouble || (!math.IsNaN(want) && math.Float64bits(value) != math.Float64bits(want)) || (math.IsNaN(want) && !math.IsNaN(value)) {
							t.Fatalf("got %#v, want %#v", *got, tc.want)
						}
					} else if !reflect.DeepEqual(*got, tc.want) {
						t.Fatalf("got %#v, want %#v", *got, tc.want)
					}
					if control.calls != 1 {
						t.Fatalf("control encoded %d times", control.calls)
					}
				})
			}
			if protocol == "v1" {
				checkNoPendingRequests(t, s)
			}
		})
	}
}

func TestPublicJSONNumericV0MissingFrames(t *testing.T) {
	s, _ := scriptedSession(t, "v0", false, nil)
	m, err := GetNamedMap[string, int32](s, "numeric-v0-framing")
	if err != nil {
		t.Fatal(err)
	}
	rpc := &numericJSONReplyClient{}
	m.getBaseClient().client = rpc
	for _, name := range []string{"aggregator.LongSum", "aggregator.DoubleAverage"} {
		for _, tc := range []struct {
			name  string
			reply *wrapperspb.BytesValue
		}{
			{"missing response", nil},
			{"nil payload", wrapperspb.Bytes(nil)},
			{"empty payload", wrapperspb.Bytes([]byte{})},
			{"header only", wrapperspb.Bytes([]byte{0x15})},
		} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				rpc.answer = tc.reply
				control := finalControl[any](t, numericJSONControl(name))
				if got, err := Aggregate(t.Context(), m, control); err == nil || got != nil {
					t.Fatalf("accepted incomplete frame: %v %v", got, err)
				}
			})
		}
		// Both explicit JSON null and a subsequent scalar remain usable on
		// the same handle after each collection of rejected frames.
		for _, raw := range []string{"null", "7"} {
			rpc.answer = wrapperspb.Bytes([]byte("\x15" + raw))
			got, err := Aggregate(t.Context(), m, finalControl[any](t, numericJSONControl(name)))
			if err != nil || (raw == "null") != (got == nil) {
				t.Fatalf("reuse %s: %v %v", raw, got, err)
			}
		}
	}
}

func TestPublicJSONNumericV1Terminals(t *testing.T) {
	ready, _ := scriptedSession(t, "v1", false, nil)
	for _, name := range []string{"aggregator.LongSum", "aggregator.DoubleAverage"} {
		for _, mode := range []string{"complete", "empty", "missing", "missing payload", "wrong payload", "duplicate", "error after value", "error after empty"} {
			t.Run(name+"/"+mode, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					source, writer := pageTestMap(ready)
					close(writer.resume)
					manager := source.session.v1StreamManagerCache
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					var result *any
					control := finalControl[any](t, a.Priority(0, 0, 0, finalControl[any](t, numericJSONControl(name))))
					done := runListenerOp(func() error {
						var err error
						result, err = Aggregate(ctx, source, control)
						return err
					})
					id := <-writer.sent
					switch mode {
					case "missing":
					case "missing payload":
						manager.processResponse(id, &responseMessage{namedCacheResponse: &pb1.NamedCacheResponse{}})
					case "wrong payload":
						wrong, err := anypb.New(wrapperspb.Bool(true))
						if err != nil {
							t.Fatal(err)
						}
						manager.processResponse(id, &responseMessage{namedCacheResponse: &pb1.NamedCacheResponse{Message: wrong}})
					default:
						frame := "\x157"
						if strings.Contains(mode, "empty") {
							frame = ""
						}
						sendPageBytes(t, manager, id, frame)
						// Even a correctly typed empty BytesValue stays provisional.
						synctest.Wait()
						select {
						case err := <-done:
							t.Fatalf("returned before Complete: %v", err)
						default:
						}
						manager.processResponse(id+1000, &responseMessage{complete: true})
						synctest.Wait()
						select {
						case err := <-done:
							t.Fatalf("unrelated Complete released result: %v", err)
						default:
						}
						if mode == "duplicate" {
							sendPageBytes(t, manager, id, frame)
						}
						if strings.HasPrefix(mode, "error") {
							message := "numeric rejected"
							manager.processResponse(id, &responseMessage{err: &message})
						}
					}
					manager.processResponse(id, &responseMessage{complete: true})
					err := <-done
					if mode == "complete" {
						var want any = int64(7)
						if name == "aggregator.DoubleAverage" {
							want = float64(7)
						}
						if err != nil || result == nil || !reflect.DeepEqual(*result, want) {
							t.Fatalf("result=%v err=%v", result, err)
						}
					} else if mode == "empty" {
						if err != nil || result != nil {
							t.Fatalf("empty typed result=%v err=%v", result, err)
						}
					} else if err == nil || result != nil {
						t.Fatalf("accepted %s: %v %v", mode, result, err)
					} else {
						want := "missing Aggregate response"
						switch mode {
						case "wrong payload":
							want = "unable to unpack unwrapBytes"
						case "duplicate":
							want = "multiple Aggregate responses"
						case "error after value", "error after empty":
							want = "error: numeric rejected"
						}
						if !strings.Contains(err.Error(), want) {
							t.Fatalf("%s returned %v, want %q", mode, err, want)
						}
					}
					checkNoPendingRequests(t, source.session)
					var next *int64
					reuse := runListenerOp(func() error {
						var err error
						next, err = Aggregate(ctx, source, a.LongSum(e.Identity[int64]()))
						return err
					})
					nextID := <-writer.sent
					sendPageBytes(t, manager, nextID, "\x1571")
					manager.processResponse(nextID, &responseMessage{complete: true})
					if err := <-reuse; err != nil || next == nil || *next != 71 {
						t.Fatalf("same-stream reuse: %v %v", next, err)
					}
					checkNoPendingRequests(t, source.session)
				})
			})
		}
	}
}

type numericJSONCheckedResult struct{ Raw string }

func (r *numericJSONCheckedResult) UnmarshalJSON(data []byte) error {
	if string(data) != "7" && string(data) != `"Infinity"` {
		panic("invalid primitive result reached application decoder")
	}
	r.Raw = string(data)
	return nil
}

func TestPublicJSONNumericBeforeDecoder(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := scriptedSession(t, protocol, false, nil)
			m, err := GetNamedMap[string, int32](s, "numeric-decoder")
			if err != nil {
				t.Fatal(err)
			}
			rpc := &numericJSONReplyClient{}
			if protocol == "v0" {
				m.getBaseClient().client = rpc
			}
			for _, tc := range []struct {
				name, valid string
				invalid     []string
			}{
				{"aggregator.LongSum", "7", []string{`"7"`, "7.0", "9223372036854775808", `"NaN"`, "true", "{}", "[]"}},
				{"aggregator.DoubleAverage", `"Infinity"`, []string{`"7"`, `"nan"`, `"+Infinity"`, "1e999", "true", "{}", "[]"}},
			} {
				for _, raw := range tc.invalid {
					control := finalControl[numericJSONCheckedResult](t, numericJSONControl(tc.name))
					got, err := numericJSONCall(t, protocol, m, calls, rpc, control, []byte("\x15"+raw))
					if err == nil || got != nil || control.calls != 1 {
						t.Fatalf("accepted %s %s: %v %v encoded=%d", tc.name, raw, got, err, control.calls)
					}
				}
				control := finalControl[numericJSONCheckedResult](t, numericJSONControl(tc.name))
				got, err := numericJSONCall(t, protocol, m, calls, rpc, control, []byte("\x15"+tc.valid))
				if err != nil || got == nil || got.Raw != tc.valid || control.calls != 1 {
					t.Fatalf("valid decoder/reuse: %v %v encoded=%d", got, err, control.calls)
				}
			}
			if protocol == "v1" {
				checkNoPendingRequests(t, s)
			}
		})
	}
}

func TestPublicJSONNumericRequiredExtractors(t *testing.T) {
	names := []string{
		"aggregator.LongSum", "aggregator.LongMin", "aggregator.LongMax",
		"aggregator.DoubleSum", "aggregator.DoubleAverage", "aggregator.DoubleMin", "aggregator.DoubleMax",
	}
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := scriptedSession(t, protocol, false, nil)
			m, err := GetNamedMap[string, int32](s, "numeric-required-extractors")
			if err != nil {
				t.Fatal(err)
			}
			trap := &aggregateTrap{}
			if protocol == "v0" {
				m.getBaseClient().client = trap
			}
			func() {
				// A failed control must not wait for connection readiness either.
				release, err := s.connectGate.enter(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer release()
				for _, name := range names {
					for _, kind := range []string{"missing", "null", "updater"} {
						body := map[string]any{"@class": name}
						if kind == "null" {
							body["extractor"] = nil
						} else if kind == "updater" {
							body["extractor"] = map[string]any{"@class": "extractor.UniversalUpdater", "name": "n"}
						}
						for _, nested := range []bool{false, true} {
							var encoded any = body
							if nested {
								encoded = map[string]any{"@class": "aggregator.CompositeAggregator", "aggregators": []any{a.Count(), body}}
							}
							control := finalControl[any](t, encoded)
							var result *any
							done := runListenerOp(func() error {
								var err error
								result, err = Aggregate(t.Context(), m, control)
								return err
							})
							select {
							case err := <-done:
								if err == nil || result != nil || control.calls != 1 || trap.calls != 0 {
									t.Fatalf("%s %s nested=%v: result=%v err=%v encodings=%d dispatches=%d", name, kind, nested, result, err, control.calls, trap.calls)
								}
							case call := <-calls:
								call.send(t, "reject")
								_ = receiveListener(t, done)
								t.Fatalf("dispatched %s with %s extractor", name, kind)
							case <-time.After(3 * time.Second):
								t.Fatalf("%s %s reached blocked readiness", name, kind)
							}
						}
					}
				}
			}()
			rpc := &numericJSONReplyClient{}
			if protocol == "v0" {
				m.getBaseClient().client = rpc
			}
			for _, name := range names {
				for _, extractor := range []any{
					e.Identity[int64](),
					map[string]any{"@class": "example.CustomExtractor", "extractor": nil, "value": nil},
				} {
					body := map[string]any{"@class": name, "extractor": extractor}
					control := finalControl[any](t, body)
					got, err := numericJSONCall(t, protocol, m, calls, rpc, control, []byte("\x157"))
					var want any = int64(7)
					if strings.Contains(name, "Double") {
						want = float64(7)
					}
					if err != nil || got == nil || !reflect.DeepEqual(*got, want) || control.calls != 1 {
						t.Fatalf("valid %s: result=%v err=%v encodings=%d", name, got, err, control.calls)
					}
				}
			}
			if protocol == "v1" {
				checkNoPendingRequests(t, s)
			}
		})
	}
}

var _ json.Unmarshaler = (*numericJSONCheckedResult)(nil)
