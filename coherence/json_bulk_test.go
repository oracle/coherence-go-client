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
	"math"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/grpc"
)

type bulkClient struct{ *nearTestClient }

func (c bulkClient) InvokeAll(ctx context.Context, req *pb.InvokeAllRequest, _ ...grpc.CallOption) (pb.NamedCacheService_InvokeAllClient, error) {
	return c.GetAll(ctx, &pb.GetAllRequest{Key: req.Keys})
}

func TestJSONBulkResults(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[string, string](s, "bulk")
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			bc := m.getBaseClient()
			rpc := bulkClient{&nearTestClient{NamedCacheServiceClient: bc.client, bulk: make(chan *nearTestRows)}}
			if protocol == "v0" {
				bc.client = rpc
			}
			// Each request has one present key and may omit the other.
			respond := func(get bool, keys ...string) {
				t.Helper()
				var frames [][]byte
				var send func([]byte, []byte) error
				if protocol == "v0" {
					call := receiveListener(t, rpc.bulk)
					frames = call.keys
					send = func(k, v []byte) error { call.rows <- &pb.Entry{Key: k, Value: v}; return nil }
					defer close(call.rows)
				} else {
					call := receiveListener(t, calls)
					if get {
						req := new(pb1.CollectionOfBytesValues)
						if err := call.payload.UnmarshalTo(req); err != nil {
							t.Fatal(err)
						}
						frames = req.Values
					}
					send = call.row
					defer call.send(t, "ack")
				}
				if get && (len(frames) != 2 || string(frames[0]) != "\x15\"ok\"" || string(frames[1]) != "\x15\"missing\"") {
					t.Fatalf("unexpected GetAll request %q", frames)
				}
				for _, token := range keys {
					var key []byte
					if token != "" {
						key = []byte("\x15" + token)
					}
					if err := send(key, []byte("\x15\"good\"")); err != nil {
						t.Fatal(err)
					}
				}
			}
			keys := []string{"ok", "missing"}
			reads := []string{"ok", "ok", "missing"}
			proc := processors.ExtractWith(extractors.Identity[string]())
			for _, op := range []string{"get", "invoke", "filter"} {
				for _, bad := range []string{`"\u006fk"`, `"unsolicited"`, `{"@class":"math.BigInt","value":"1"}`, "null", ""} {
					if op == "filter" && bad == `"unsolicited"` {
						continue
					}
					var rows <-chan *StreamedEntry[string, string]
					switch op {
					case "get":
						rows = m.GetAll(ctx, reads)
					case "invoke":
						rows = InvokeAllKeys[string, string, string](ctx, m, keys, proc)
					case "filter":
						rows = InvokeAllFilter[string, string, string](ctx, m, filters.Always(), proc)
					}
					respond(op == "get", `"ok"`, bad)
					if row := receiveListener(t, rows); row == nil || row.Err != nil || row.Key != "ok" || row.Value != "good" {
						t.Fatalf("%s first row %+v", op, row)
					}
					if row := receiveListener(t, rows); row == nil || !errors.Is(row.Err, ErrInvalidJSONKey) || receiveListener(t, rows) != nil {
						t.Fatalf("%s bad key %q: %+v", op, bad, row)
					}
				}
			}
			var reader *NearReader[string, string]
			done := runListenerOp(func() error { var err error; reader, err = NewNearReader(ctx, m); return err })
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
			for _, bad := range []string{`"extra"`, `"\u006fk"`} {
				var rows []Entry[string, *string]
				done = runListenerOp(func() error { var err error; rows, err = reader.GetAll(ctx, reads); return err })
				respond(true, `"ok"`, bad)
				if err := receiveListener(t, done); !errors.Is(err, ErrInvalidJSONKey) || rows != nil || reader.Stats().Size() != 0 {
					t.Fatalf("partial batch %v %v, size %d", rows, err, reader.Stats().Size())
				}
			}
			done = runListenerOp(func() error {
				rows, err := reader.GetAll(ctx, reads)
				if err == nil && (len(rows) != 1 || rows[0].Key != "ok" || rows[0].Value == nil || *rows[0].Value != "good") {
					return errors.New("missing result after prior failure")
				}
				return err
			})
			respond(true, `"\u006fk"`)
			requireListenerSuccess(t, done)
			if reader.Stats().Size() != 1 {
				t.Fatal("valid batch not cached")
			}
			done = runListenerOp(func() error { reader.Close(); return nil })
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
		})
	}
}

func TestJSONBulkTargets(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[any, int](s, "targets")
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			reject := func(err error) {
				t.Helper()
				if !errors.Is(err, ErrInvalidJSONKey) {
					t.Fatalf("expected key error, got %v", err)
				}
			}
			aliases := []any{1, int64(1)}
			entries := map[any]int{1: 7, int64(1): 8}
			reject(m.PutAll(ctx, entries))
			reject(InvokeAllKeysBlind(ctx, m, aliases, processors.Touch()))
			_, err = AggregateKeys(ctx, m, aliases, aggregators.Count())
			reject(err)
			for _, key := range []any{nil, math.Copysign(0, -1), math.Inf(1), "\xff", []string{"bad"}} {
				reject((<-m.GetAll(ctx, []any{"ok", key})).Err)
			}
			for _, control := range []any{
				filters.InKeySet(filters.Always(), aliases...),
				processors.ConditionalPutAll(filters.Always(), entries),
				processors.Touch().AndThen(processors.VersionedPutAll(entries, true, false)),
			} {
				_, err = s.encodeControl(control)
				reject(err)
			}
			select {
			case call := <-calls:
				t.Fatalf("invalid request dispatched: %v", call.request)
			default:
			}
		})
	}
}

func TestJSONEmbeddedKeys(t *testing.T) {
	type lossy struct {
		ID     int    `json:"id"`
		Tenant string `json:"-"`
	}
	k := lossy{1, "east"}
	if _, err := (jsonKeySerializer[lossy]{}).Serialize(k); !errors.Is(err, ErrInvalidJSONKey) {
		t.Fatalf("lossy key: %v", err)
	}
	if _, err := json.Marshal(filters.InKeySet(filters.Always(), k)); !errors.Is(err, ErrInvalidJSONKey) {
		t.Fatalf("lossy restriction: %v", err)
	}
	if raw, err := json.Marshal(k); err != nil || string(raw) != `{"id":1}` {
		t.Fatal("ordinary value serialization changed")
	}
	checkZeroKey(t, 0)
	checkZeroKey(t, false)
	checkZeroKey(t, "")
}

func checkZeroKey[K comparable](t *testing.T, key K) {
	t.Helper()
	token, _ := json.Marshal(key)
	for _, proc := range []processors.Processor{
		processors.ConditionalPutAll(filters.Always(), map[K]int{key: 0}),
		processors.VersionedPutAll(map[K]int{key: 0}, true, false),
	} {
		raw, err := json.Marshal(proc)
		if err != nil || !bytes.Contains(raw, append([]byte(`"key":`), token...)) {
			t.Fatalf("lost %q: %s %v", token, raw, err)
		}
	}
}

func TestJSONBulkCompoundIdentity(t *testing.T) {
	type key struct {
		ID   int64     `json:"id"`
		Tags [1]string `json:"tags"`
	}
	s := &Session{sessOpts: &SessionOptions{Format: "json"}}
	serializer := sessionKeySerializer[key](s)
	target := key{1<<53 + 1, [1]string{"a<b"}}
	frames, err := serializeKeys(serializer, []key{target})
	if err != nil {
		t.Fatal(err)
	}
	rows := newBulkRows(serializer, frames)
	frame := func(token string) []byte { return []byte("\x15" + token) }
	for _, token := range []string{
		`{"tags":["a<b"],"id":9007199254740993}`,
		`{"id":9007199254740992,"tags":["a<b"]}`,
		`{"id":9007199254740993,"\u0069d":9007199254740993,"tags":["a<b"]}`,
	} {
		if _, err = rows.decode(frame(token)); !errors.Is(err, ErrInvalidJSONKey) {
			t.Fatalf("accepted %s: %v", token, err)
		}
	}
	for i, token := range []string{`{ "id" : 9007199254740993, "tags" : ["\u0061<b"] }`, `{"id":9007199254740993,"tags":["a<b"]}`} {
		got, err := rows.decode(frame(token))
		if i == 0 && (err != nil || got == nil || *got != target) {
			t.Fatalf("rejected equivalent %s: %v", token, err)
		}
		if i == 1 && !errors.Is(err, ErrInvalidJSONKey) {
			t.Fatalf("accepted repeated %s: %v", token, err)
		}
	}
	floats := sessionKeySerializer[[1]float64](s)
	for _, n := range []float64{math.Copysign(0, -1), 1000000000000000128} {
		k := [1]float64{n}
		if _, err := floats.Serialize(k); !errors.Is(err, ErrInvalidJSONKey) {
			t.Fatalf("lossy write %v", k)
		}
		wire, _ := json.Marshal(k)
		if _, err := floats.Deserialize(frame(string(wire))); !errors.Is(err, ErrInvalidJSONKey) {
			t.Fatalf("lossy read %s", wire)
		}
	}
}
