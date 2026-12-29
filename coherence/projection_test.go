/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

func TestProjectionControl(t *testing.T) {
	f := newProjectionFilter(filters.Always(), extractors.Extract[int32]("length()"))
	// Java ExternalizableHelper.toBinary with a MapEventTransformerFilter
	// wrapping an E_ALL event filter and one ExtractorEventTransformer.
	const want = "15980100008f0100004107013d00404001b90100004a0101800300004e086c656e6774682829404040"
	frame, err := pof.NewCodec(nil).MarshalControl(f)
	if err != nil || hex.EncodeToString(frame) != want {
		t.Fatalf("%x %v", frame, err)
	}
	data, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Class       string             `json:"@class"`
		Filter      struct{ Mask int } `json:"filter"`
		Transformer struct {
			Class                      string `json:"@class"`
			ExtractorOld, ExtractorNew struct{ Name string }
		}
	}
	if err = json.Unmarshal(data, &got); err != nil || got.Class != "util.filter.MapEventTransformerFilter" || got.Filter.Mask != 7 || got.Transformer.Class != "util.transformer.ExtractorEventTransformer" || got.Transformer.ExtractorNew.Name != "length()" || got.Transformer.ExtractorOld.Name != "length()" {
		t.Fatalf("%s %v", data, err)
	}
}

func TestProjectionValidation(t *testing.T) {
	m := &NamedMapClient[string, string]{}
	receive := func(ProjectedEvent[string, int32], error) {}
	for _, invalid := range []extractors.ValueExtractor[any, int32]{nil, extractors.Key[int32](), extractors.Pof[int32](0), extractors.Extract[int32]("")} {
		if _, err := ListenProjected(t.Context(), m, nil, invalid, receive); err == nil {
			t.Fatalf("accepted %T", invalid)
		}
	}
	for _, invalid := range []filters.Filter{filters.Always().AssociatedWith("anchor"), filters.NewEventFilterFromMask(filters.MaskAll)} {
		if _, err := ListenProjected(t.Context(), m, invalid, extractors.Identity[int32](), receive); err == nil {
			t.Fatalf("accepted %T", invalid)
		}
	}
	if _, err := ListenProjected(t.Context(), m, nil, extractors.Identity[int32](), nil); err == nil {
		t.Fatal("accepted nil callback")
	}
}

func TestProjectionDecoding(t *testing.T) {
	m := &NamedMapClient[string, string]{baseClient: &baseClient[string, string]{keySerializer: NewSerializer[string]("json")}}
	key := []byte("\x15\"key\"")
	codec := NewSerializer[int32]("json")
	old := []byte("\x153")
	e, err := decodeProjection(newMapEvent(m, &v0.MapEventResponse{Id: 3, Key: key, OldValue: old, Synthetic: true, TransformationState: v0.MapEventResponse_TRANSFORMED}), codec)
	if err != nil || e.Key != "key" || e.Old == nil || *e.Old != 3 || e.New != nil || !e.Synthetic || e.Expired != nil || e.Type != EntryDeleted {
		t.Fatalf("%+v %v", e, err)
	}
	event := newMapEventV1(m, &v1.MapEventMessage{Id: 3, Key: key, OldValue: old, Synthetic: true, Expired: true, TransformationState: v1.MapEventMessage_TRANSFORMED})
	e, err = decodeProjection(event, codec)
	if err != nil || e.Expired == nil || !*e.Expired || e.New != nil {
		t.Fatalf("%+v %v", e, err)
	}
	bad := []byte("bad")
	event.oldValueBytes = &bad
	if _, err = decodeProjection(event, codec); err == nil {
		t.Fatal("accepted invalid projection")
	}
	event.oldValueBytes = nil
	event.transformed = false
	if _, err = decodeProjection(event, codec); err == nil {
		t.Fatal("accepted original value as projection")
	}
}

func TestProjectionRegistration(t *testing.T) {
	for _, protocol := range []string{"v0", "v1"} {
		t.Run(protocol, func(t *testing.T) {
			s, calls := newListenerSession(t, protocol, false)
			m, err := GetNamedMap[int, string](s, "events")
			if err != nil {
				t.Fatal(err)
			}
			var sub *ProjectionSubscription
			add := func(ctx context.Context) error {
				var err error
				sub, err = ListenProjected(ctx, m, nil, extractors.Extract[int32]("length()"), func(ProjectedEvent[int, int32], error) {})
				return err
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if !errors.Is(add(ctx), context.Canceled) {
				t.Fatal("registration ignored cancellation")
			}
			result := runListenerOp(func() error { return add(t.Context()) })
			receiveListener(t, calls).send(t, "reject")
			if receiveListener(t, result) == nil || sub != nil || len(GetFilterListenerGroupMap(m)) != 0 {
				t.Fatal("rejected projection retained")
			}
			result = runListenerOp(func() error { return add(t.Context()) })
			first := receiveListener(t, calls)
			first.send(t, "ack")
			requireListenerSuccess(t, result)
			if !errors.Is(sub.Close(ctx), context.Canceled) {
				t.Fatal("close ignored cancellation")
			}
			result = runListenerOp(func() error { return sub.Close(t.Context()) })
			last := receiveListener(t, calls)
			if !first.subscribe || last.subscribe || first.filterID == 0 || last.filterID != first.filterID {
				t.Fatal("incorrect projection registration")
			}
			last.send(t, "ack")
			requireListenerSuccess(t, result)
			if err := sub.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
}
