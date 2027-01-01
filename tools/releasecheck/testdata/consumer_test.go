/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package consumer_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/oracle/coherence-go-client/v2/coherence"
	"github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPublicSerializers(t *testing.T) {
	const value int64 = 2305843009213693953
	serializers := []coherence.Serializer[int64]{
		coherence.NewSerializer[int64]("json"),
		pof.NewSerializer[int64](pof.NewCodec(nil)),
	}
	for _, s := range serializers {
		t.Run(s.Format(), func(t *testing.T) {
			wire, err := s.Serialize(value)
			if err != nil {
				t.Fatal(err)
			}
			got, err := s.Deserialize(wire)
			if err != nil || got == nil || *got != value {
				t.Fatalf("exact round trip: %v, %v", got, err)
			}
		})
	}
}

func TestPublicNumericControls(t *testing.T) {
	i := extractors.Identity[int64]()
	controls := map[string]any{
		"LongMin": aggregators.LongMin(i), "LongMax": aggregators.LongMax(i), "LongSum": aggregators.LongSum(i),
		"DoubleMin": aggregators.DoubleMin(i), "DoubleMax": aggregators.DoubleMax(i),
		"DoubleSum": aggregators.DoubleSum(i), "DoubleAverage": aggregators.DoubleAverage(i),
	}
	for name, control := range controls {
		wire, err := json.Marshal(control)
		if err != nil {
			t.Fatal(err)
		}
		var got struct {
			Class string `json:"@class"`
		}
		if err = json.Unmarshal(wire, &got); err != nil || got.Class != "aggregator."+name {
			t.Fatalf("%s: %s, %v", name, wire, err)
		}
	}
}

func TestIndependentComposition(t *testing.T) {
	chain := processors.Nop().AndThen(processors.ConditionalPut(filters.Always(), int32(7)))
	before, err := json.Marshal(chain)
	if err != nil {
		t.Fatal(err)
	}
	extended := chain.AndThen(processors.ExtractWith(extractors.Identity[int32]()))
	after, err := json.Marshal(chain)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("original chain changed: %s -> %s (%v)", before, after, err)
	}
	other, err := json.Marshal(extended)
	if err != nil || bytes.Equal(other, before) {
		t.Fatalf("extended chain missing new step: %s (%v)", other, err)
	}
}

func TestNestedLocalSelection(t *testing.T) {
	type child struct {
		Enabled bool `json:"enabled"`
	}
	type record struct {
		Child *child `json:"child"`
	}
	selectRow, err := filters.CompileLocalEntry[string, record](filters.Equal(extractors.Extract[bool]("child.enabled"), true))
	if err != nil {
		t.Fatal(err)
	}
	if !selectRow("yes", &record{Child: &child{Enabled: true}}) || selectRow("no", &record{Child: &child{}}) || selectRow("null", nil) {
		t.Fatal("unexpected nested Boolean selection")
	}
}

// Exercise these exports from the packaged module without a server connection.
func TestPublicSessionObservability(t *testing.T) {
	metrics := coherence.NewRPCMetrics()
	var options coherence.SessionOptions
	coherence.WithUnaryInterceptors(metrics.UnaryClientInterceptor())(&options)
	coherence.WithStreamInterceptors(metrics.StreamClientInterceptor())(&options)
	// SessionOptions was comparable before the hooks were added.
	if copy := options; copy != options {
		t.Fatal("copied session options differ")
	}
	want := status.Error(codes.Unavailable, "consumer-controlled failure")
	calls := 0
	err := metrics.UnaryClientInterceptor()(context.Background(), "/consumer/unknown", nil, nil, nil,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			calls++
			return want
		})
	if err != want || calls != 1 {
		t.Fatalf("interceptor changed outcome or replayed call: %v, %d", err, calls)
	}
	rows := metrics.Snapshot()
	if len(rows) != 1 || rows[0].Method != "unknown" || rows[0].Type != "unary" || rows[0].Started != 1 || rows[0].Active != 0 || len(rows[0].Outcomes) != 1 {
		t.Fatalf("unexpected public snapshot: %+v", rows)
	}
	if result := rows[0].Outcomes[0]; result.Code != codes.Unavailable || result.Completed != 1 {
		t.Fatalf("unexpected outcome: %+v", result)
	}
	rows[0].Outcomes[0].Completed = 99
	if metrics.Snapshot()[0].Outcomes[0].Completed != 1 {
		t.Fatal("exporting a snapshot changed the collector")
	}
}

func TestPublicTopicLifecycleGuards(t *testing.T) {
	ctx := context.Background()
	var topic coherence.NamedTopic[string]
	var sub coherence.Subscriber[string]
	if _, err := coherence.ChannelCount(ctx, topic); !errors.Is(err, coherence.ErrTopicDestroyedOrReleased) {
		t.Fatalf("missing topic: %v", err)
	}
	if _, err := coherence.RemainingMessages(ctx, topic, "release-consumer"); !errors.Is(err, coherence.ErrTopicDestroyedOrReleased) {
		t.Fatalf("missing group's topic: %v", err)
	}
	if _, err := coherence.OwnedChannels(ctx, sub); !errors.Is(err, coherence.ErrSubscriberClosed) {
		t.Fatalf("missing subscriber: %v", err)
	}
	if err := coherence.SubscriberHeartbeat(ctx, sub); !errors.Is(err, coherence.ErrSubscriberClosed) {
		t.Fatalf("missing subscriber heartbeat: %v", err)
	}
}
