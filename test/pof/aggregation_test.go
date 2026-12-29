/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package pof_test

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence"
	a "github.com/oracle/coherence-go-client/v2/coherence/aggregators"
	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	v0 "github.com/oracle/coherence-go-client/v2/proto"
	v1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// AggregationFixtures.java at coherence-py-client@22cb3099ddfb419274f14eaa0e8188048c7885dd.
//
//go:embed testdata/aggregation.hex
var aggregationFrames []byte

func (p *restartProxy) aggregateReply(control []byte) (*wrapperspb.BytesValue, error) {
	if err := p.checkControl(control); err != nil {
		return nil, err
	}
	select {
	case frame := <-p.aggregates:
		return wrapperspb.Bytes(frame), nil
	default:
		return nil, errors.New("unexpected aggregation")
	}
}

func (p *restartProxy) Aggregate(_ context.Context, req *v0.AggregateRequest) (*wrapperspb.BytesValue, error) {
	return p.aggregateReply(req.Aggregator)
}

func (p *restartProxy) aggregateV1(stream v1.ProxyService_SubChannelServer, id int64, op *v1.NamedCacheRequest) error {
	var exec v1.ExecuteRequest
	if err := op.Message.UnmarshalTo(&exec); err != nil {
		return err
	}
	reply, err := p.aggregateReply(exec.Agent)
	if err != nil {
		return err
	}
	msg, err := anypb.New(reply)
	if err != nil {
		return err
	}
	return sendCacheResponse(stream, id, &v1.NamedCacheResponse{CacheId: op.GetCacheId(), Message: msg})
}

type aggregateCase struct {
	frame []byte
	run   func(context.Context, coherence.NamedMap[string, int64]) error
}

func aggregation[R any](agent a.Aggregator[R], frame []byte, want R) aggregateCase {
	return aggregateCase{frame, func(ctx context.Context, m coherence.NamedMap[string, int64]) error {
		got, err := coherence.Aggregate(ctx, m, agent)
		if err != nil {
			return err
		}
		if got == nil || !reflect.DeepEqual(*got, want) {
			return fmt.Errorf("got %v, want %v", got, want)
		}
		return nil
	}}
}

func TestJavaAggregators(t *testing.T) {
	if digest := fmt.Sprintf("%x", sha256.Sum256(aggregationFrames)); digest != "18ee6426fb639e2e6d655b04ee82907fbf5991b4e2e76a1f4dce65d63831f357" {
		t.Fatalf("aggregation digest: %s", digest)
	}
	frames := map[string][]byte{}
	for _, line := range strings.Split(strings.TrimSpace(string(aggregationFrames)), "\n") {
		name, value, _ := strings.Cut(line, " ")
		frames[name] = aggregateHex(t, value)
	}
	id := extractors.Identity[int64]()
	count := a.Count()
	minLong := aggregateHex(t, "154201")
	integer := aggregateHex(t, "154101")
	group := aggregateHex(t, "155b0142014101")
	groups := a.AggregationResult[int64, int64]{Entries: []a.Entry[int64, int64]{{Key: 1, Value: 1}}}
	cases := map[string]aggregateCase{
		"min":       aggregation(a.Min(id), minLong, int64(1)),
		"max":       aggregation(a.Max(id), minLong, int64(1)),
		"sum":       aggregation(a.Sum(id), frames["sumResult"], *big.NewRat(25, 2)),
		"average":   aggregation(a.Average(id), frames["averageResult"], *big.NewRat(166666667, 100000000)),
		"distinct":  aggregation(a.Distinct(id), frames["emptyDistinct"], []int64{}),
		"top":       aggregation(a.TopValues(id, 2), frames["topResult"], []int64{1, 0}),
		"largeTop":  aggregation(a.TopValues(id, 23), frames["topResult"], []int64{1, 0}),
		"rank":      aggregation(a.TopN[int64, int64](extractors.Extract[int64]("balance"), true, 1), aggregateHex(t, "1557014201"), []int64{1}),
		"group":     aggregation(a.GroupBy(id, count), group, groups),
		"having":    aggregation(a.GroupByWhen(id, count, filters.Greater(extractors.Identity[int32](), 1)), group, groups),
		"priority":  aggregation(a.Priority(0, 0, 0, count), integer, int64(1)),
		"schedule":  aggregation(a.Priority(-1, 2000, 1, count), integer, int64(1)),
		"compact":   aggregation(a.Priority(1, 22, 1, count), integer, int64(1)),
		"reduce":    aggregation(a.Reduce[string](id), frames["emptyReduce"], a.AggregationResult[string, int64]{Entries: []a.Entry[string, int64]{}}),
		"composite": aggregation(a.Composite(count, a.Sum(id)), aggregateHex(t, "155502410047a21302"), []any{int32(0), pof.Decimal{Unscaled: *big.NewInt(1250), Scale: 2}}),
	}
	if len(cases)+7 != len(frames) {
		t.Fatal("incomplete aggregation coverage")
	}
	checkResultFrames(t, frames)
	for _, protocol := range []int32{0, 1} {
		t.Run(fmt.Sprint("v", protocol), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			addr, _, proxy := startProxy(t, "127.0.0.1:0", protocol, 0)
			s, err := coherence.NewSession(ctx, coherence.WithAddress(addr), coherence.WithPlainText(), coherence.WithFormat("pof"), coherence.WithScope("pof"))
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			m, err := coherence.GetNamedMap[string, int64](s, "aggregation")
			if err != nil {
				t.Fatal(err)
			}
			for name, test := range cases {
				proxy.controls <- frames[name]
				proxy.aggregates <- test.frame
				if err = test.run(ctx, m); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				if len(proxy.controls) != 0 || len(proxy.aggregates) != 0 {
					t.Fatalf("%s: no matching request", name)
				}
			}
			recorder := a.QueryRecorder(a.Explain)
			if !reflect.DeepEqual(frames["record"], recorderFrames(t)["explain"]) {
				t.Fatal("inconsistent QueryRecorder fixtures")
			}
			for _, unsupported := range []any{
				recorder, a.Composite(count, recorder), a.Priority(0, 0, 0, recorder),
				a.GroupBy(extractors.Multi("owner,balance"), count), a.TopValues(id, -1), a.TopValues(id, 0),
				a.Priority(-2, 0, 0, count), a.Priority(0, -2, 0, count), a.Priority(0, 0, 3, count),
				a.Sum[int64](nil), a.Max(extractors.Identity[uint64]()), a.Composite(), filters.Always(),
			} {
				_, err = coherence.Aggregate(ctx, m, a.Composite(count, unsupported))
				if !errors.Is(err, pof.ErrUnsupported) {
					t.Fatalf("unexpected error for nested %T: %v", unsupported, err)
				}
			}
		})
	}
}

func aggregateHex(t *testing.T, s string) []byte {
	t.Helper()
	data, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func checkResultFrames(t *testing.T, frames map[string][]byte) {
	t.Helper()
	codec := pof.NewCodec(nil)
	for name, want := range map[string]struct {
		unscaled string
		scale    int32
	}{
		"sumResult": {"1250", 2}, "averageResult": {"166666667", 8}, "largeResult": {"-1234567890123456789012345678901234", 4},
	} {
		result, err := codec.DecodeAggregation(frames[name])
		d, ok := result.(pof.Decimal)
		if err != nil || !ok || d.Scale != want.scale || d.Unscaled.String() != want.unscaled {
			t.Fatalf("%s: %v, %v", name, result, err)
		}
	}
	// Cache reads retain the original decimal width and array encoding.
	// Aggregation above still exposes the established operation result types.
	for name, want := range map[string]any{
		"sumResult": pof.BigDecimal{Unscaled: pof.BigIntegerOf(1250), Scale: 2, Bits: 32},
		"topResult": pof.ObjectArray{int64(1), int64(0)},
	} {
		value, err := pof.NewSerializer[any](codec).Deserialize(frames[name])
		if err != nil || value == nil || !reflect.DeepEqual(*value, want) {
			t.Fatalf("%s cache value %v, want %v: %v", name, value, want, err)
		}
	}
	for _, name := range []string{"emptyDistinct", "emptyReduce"} {
		if _, err := pof.NewSerializer[any](codec).Deserialize(frames[name]); err == nil {
			t.Fatalf("%s accepted as cache value", name)
		}
	}
	for _, bad := range []string{"155701", "154780dac40900", "154701a101", "154900", "150b0140", "151100006440", "1547800000", "154981818181818181818181818181818181818181810000", "15470100ff", "155502410184040040"} {
		if v, err := codec.DecodeAggregation(aggregateHex(t, bad)); err == nil || v != nil {
			t.Fatalf("invalid result %s: %v, %v", bad, v, err)
		}
	}
}

func TestAggregationResultTypes(t *testing.T) {
	codec := pof.NewCodec(nil)
	id := extractors.Identity[int64]()
	// A negative scale multiplies. Preserve trailing zeros on the wire object.
	decimal, err := codec.DecodeAggregation(aggregateHex(t, "15470141"))
	if err != nil {
		t.Fatal(err)
	}
	scaled := decimal.(pof.Decimal).Rat()
	if scaled.Cmp(big.NewRat(100, 1)) != 0 {
		t.Fatal(&scaled)
	}

	// Never coerce a malformed or mismatched response to an empty result.
	badAggregateResult(t, a.Count(), "154200") // Long instead of Integer
	badAggregateResult(t, a.Sum(id), "154201")
	badAggregateResult(t, a.Min(id), "154101")
	badAggregateResult(t, a.TopValues(id, 2), "15550242014200") // collection instead of Object[]
	badAggregateResult(t, a.Distinct(id), "15570242014200")
	badAggregateResult(t, a.Distinct(id), "15550242014100")         // wrong width after one good row
	badAggregateResult(t, a.Reduce[string](id), "155b014e016164")   // null scalar
	badAggregateResult(t, a.GroupBy(id, a.Count()), "155b01644101") // cannot coerce a null group key to zero
	badAggregateResult(t, a.GroupBy(id, a.Count()), "155b0142014201")
	badAggregateResult(t, a.Composite(a.Count(), a.Sum(id)), "1555014101")
	badAggregateResult(t, a.Priority(0, 0, 0, a.Count()), "154201")
}

func badAggregateResult[R any](t *testing.T, agg a.Aggregator[R], frame string) {
	t.Helper()
	if result, err := a.DecodePOFResult(agg, pof.NewCodec(nil), aggregateHex(t, frame)); err == nil || result != nil {
		t.Fatalf("accepted %s for %T: %v, %v", frame, agg, result, err)
	}
}
