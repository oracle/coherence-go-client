/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"errors"
	"iter"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	pb "github.com/oracle/coherence-go-client/v2/proto"
)

func TestPOFBulkIdentities(t *testing.T) {
	type record struct{ ID int64 }
	var reg pof.Registry
	if err := pof.Register(&reg, 10001, 0, func(w *pof.Writer, k record) { w.Write(0, k.ID) }, func(r *pof.Reader) record { return record{pof.Read[int64](r, 0)} }); err != nil {
		t.Fatal(err)
	}
	codec := pof.NewKeySerializer[any](pof.NewCodec(&reg))
	keys := []any{int16(1), int32(1), int64(1), "x", pof.BinaryKey("x"), record{1},
		float32(0), float64(0), pof.Float32NegativeZero, pof.Float64NegativeZero, pof.Float32NaN, pof.Float64NaN}
	var frames [][]byte
	for _, k := range keys {
		frame, err := codec.Serialize(k)
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, frame)
	}
	rows := newBulkRows(codec, frames)
	for i := len(keys) - 1; i >= 0; i-- {
		key, err := rows.decode(frames[i])
		if err != nil || key == nil || *key != keys[i] {
			t.Fatalf("%T: %v %v", keys[i], key, err)
		}
		if _, err = rows.decode(frames[i]); !errors.Is(err, pof.ErrUnsupported) {
			t.Fatalf("duplicate %T: %v", keys[i], err)
		}
	}
}

func TestPOFBulkResponses(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := scriptedSession(t, protocol, false, nil, WithFormat("pof"))
			s.pofCodec = pof.NewCodec(nil)
			m, err := GetNamedMap[any, string](s, "bulk")
			if err != nil {
				t.Fatal(err)
			}
			bc := m.getBaseClient()
			rpc := bulkClient{&nearTestClient{NamedCacheServiceClient: bc.client, bulk: make(chan *nearTestRows)}}
			if protocol == "v0" {
				bc.client = rpc
			}
			ctx := t.Context()
			keys := []any{int32(1), "missing"}
			proc := processors.ExtractWith(extractors.Identity[string]())
			respond := func(value []byte, keys ...any) {
				t.Helper()
				var send func([]byte, []byte) error
				if protocol == "v0" {
					call := receiveListener(t, rpc.bulk)
					send = func(k, v []byte) error { call.rows <- &pb.Entry{Key: k, Value: v}; return nil }
					defer close(call.rows)
				} else {
					call := receiveListener(t, calls)
					send = call.row
					defer call.send(t, "ack")
				}
				for _, k := range keys {
					key, err := bc.keySerializer.Serialize(k)
					if err != nil {
						t.Fatal(err)
					}
					if err = send(key, value); err != nil {
						t.Fatal(err)
					}
				}
			}
			value, err := bc.valueSerializer.Serialize("valid")
			if err != nil {
				t.Fatal(err)
			}
			for _, op := range []string{"get", "explicit", "filtered"} {
				for _, extra := range []any{int32(1), int64(1)} {
					var rows <-chan *StreamedEntry[any, string]
					switch op {
					case "get":
						rows = m.GetAll(ctx, keys)
					case "explicit":
						rows = InvokeAllKeys[any, string, string](ctx, m, keys, proc)
					case "filtered":
						rows = InvokeAllFilter[any, string, string](ctx, m, filters.Always(), proc)
					}
					respond(value, keys[0], extra)
					if row := receiveListener(t, rows); row == nil || row.Key != keys[0] || row.Err != nil || row.Value != "valid" {
						t.Fatalf("%s prefix: %+v", op, row)
					}
					row := receiveListener(t, rows)
					if row == nil {
						t.Fatal("missing terminal or second row")
					}
					if op == "filtered" && extra != keys[0] {
						if row.Err != nil || row.Key != extra {
							t.Fatal(row)
						}
					} else if !errors.Is(row.Err, pof.ErrUnsupported) {
						t.Fatalf("%s extra %T: %+v", op, extra, row)
					}
					if receiveListener(t, rows) != nil {
						t.Fatal("extra reply")
					}
				}
			}
			for _, stream := range []iter.Seq2[Entry[any, *string], error]{
				StreamGetAll(ctx, m, keys), StreamInvokeAllKeys[any, string, string](ctx, m, keys, proc), StreamInvokeAllFilter[any, string, string](ctx, m, filters.Always(), proc),
			} {
				done := runListenerOp(func() error {
					count := 0
					for row, err := range stream {
						count++
						if count == 1 && err == nil && row.Key == keys[0] && row.Value != nil && *row.Value == "valid" {
							continue
						}
						if count == 2 && errors.Is(err, pof.ErrUnsupported) {
							continue
						}
						return errors.New("wrong nullable stream result")
					}
					if count != 2 {
						return errors.New("missing prefix or error")
					}
					return nil
				})
				respond(value, keys[0], keys[0])
				requireListenerSuccess(t, done)
			}
			var reader *NearReader[any, string]
			done := runListenerOp(func() error { var err error; reader, err = NewNearReader(ctx, m); return err })
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
			for _, extra := range []any{int32(1), int64(1)} {
				done = runListenerOp(func() error { _, err := reader.GetAll(ctx, keys); return err })
				respond(value, keys[0], extra)
				if err := receiveListener(t, done); !errors.Is(err, pof.ErrUnsupported) || reader.Stats().Size() != 0 {
					t.Fatalf("invalid front admission: %v", err)
				}
			}
			done = runListenerOp(func() error {
				rows, err := reader.GetAll(ctx, keys)
				if err == nil && (len(rows) != 1 || rows[0].Key != keys[0] || rows[0].Value != nil) {
					return errors.New("expected one mapped null")
				}
				return err
			})
			respond([]byte{0x15, 0x64}, keys[0])
			requireListenerSuccess(t, done)
			done = runListenerOp(func() error { reader.Close(); return nil })
			receiveListener(t, calls).send(t, "ack")
			requireListenerSuccess(t, done)
		})
	}
}
