/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package aggregators

import (
	"bytes"
	"fmt"
	"maps"

	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	"github.com/oracle/coherence-go-client/v2/internal/jsonresult"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
)

// PreparedResult owns the known wire contract and declared result bindings
// for one admitted aggregate call. It never consults the caller after dispatch.
type PreparedResult[R any] struct {
	binding Aggregator[R]
	plan    *ctl.Aggregate
	allowed map[string]struct{}
}

// PrepareResult reads the final request once, before readiness or dispatch.
func PrepareResult[R any](binding Aggregator[R], format string, frame []byte, allowed map[string]struct{}) (*PreparedResult[R], error) {
	var plan *ctl.Aggregate
	var err error
	if format == "pof" {
		plan, err = pof.AggregatePlan(frame)
	} else if len(frame) < 2 || frame[0] != 0x15 {
		err = fmt.Errorf("invalid JSON aggregate request")
	} else {
		plan, err = controls.JSONAggregate(frame[1:])
	}
	if err != nil {
		return nil, err
	}
	if containsRecord(plan) && (plan.Kind != "record" || allowed != nil) {
		return nil, fmt.Errorf("%w: QueryRecorder must be standalone without explicit keys", pof.ErrUnsupported)
	}
	budget := resultSnapshot(65536)
	value, err := budget.freeze(binding, 0)
	if err != nil {
		return nil, err
	}
	frozen, ok := value.(Aggregator[R])
	if !ok {
		return nil, fmt.Errorf("invalid aggregate result binding")
	}
	return &PreparedResult[R]{frozen, plan, maps.Clone(allowed)}, nil
}

func containsRecord(p *ctl.Aggregate) bool {
	if p == nil {
		return false
	}
	if p.Kind == "record" || containsRecord(p.Child) {
		return true
	}
	for _, child := range p.Parts {
		if containsRecord(child) {
			return true
		}
	}
	return false
}

// DecodeJSON validates known raw containers and keys before application codecs.
func (p *PreparedResult[R]) DecodeJSON(frame []byte) (*R, error) {
	if len(frame) == 0 && p.plan == nil {
		return nil, nil
	}
	if len(frame) < 2 || frame[0] != 0x15 {
		return nil, fmt.Errorf("invalid JSON aggregate result")
	}
	raw := frame[1:]
	if p.plan != nil && p.plan.Kind == "record" {
		if IsQueryRecorder(p.binding) {
			return DecodeJSONRecord(recorder[R](p.plan.Mode), raw)
		}
		record, err := pof.DecodeJSONQueryRecord(raw)
		if err != nil {
			return nil, err
		}
		if record.Type.Enum != p.plan.Mode {
			return nil, fmt.Errorf("JSON query record: expected %s, got %s", p.plan.Mode, record.Type.Enum)
		}
	}
	if err := validateWireJSON(p.plan, raw, p.allowed, make(map[*ctl.Aggregate]returnedKeys)); err != nil {
		return nil, err
	}
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, nil
	}
	var result R
	if err := jsonresult.Decode(raw, &result); err != nil {
		return nil, err
	}
	if err := validateDecodedJSON(p.plan, raw, result); err != nil {
		return nil, err
	}
	if err := ValidateSelectedJSONResult(p.binding, raw, result, p.allowed); err != nil {
		return nil, err
	}
	return &result, nil
}

// DecodePOF preserves typed conversion and key bindings after raw validation.
func (p *PreparedResult[R]) DecodePOF(codec *pof.Codec, frame []byte) (*R, error) {
	if p.plan != nil && p.plan.Kind == "record" {
		return (&queryRecorderAggregator[R]{ExplainType: EnumType{p.plan.Mode}}).decodeRecord(frame)
	}
	if err := pof.ValidateAggregateResult(frame, p.plan, p.allowed); err != nil {
		return nil, err
	}
	plan := wireReduction(p.plan, reductionPlan(p.binding, p.allowed), p.allowed)
	v, err := codec.DecodeReduction(frame, plan)
	if err == nil {
		err = checkPOFShape(p.binding, v)
	}
	if err != nil || v == nil {
		return nil, err
	}
	result, err := aggregateValue(p.binding, v)
	if err != nil {
		return nil, err
	}
	return &result, nil
}

func wireReduction(p *ctl.Aggregate, binding *ctl.Reduction, allowed map[string]struct{}) *ctl.Reduction {
	if p == nil {
		return nil
	}
	switch p.Kind {
	case "reducer":
		if binding != nil && binding.Key != nil {
			return binding
		}
		seen := make(returnedKeys)
		return &ctl.Reduction{Key: func(_ any, root []byte) error { return seen.add(root, allowed, pof.ErrUnsupported) }}
	case "group":
		var child *ctl.Reduction
		if binding != nil {
			child = binding.Group
		}
		if part := wireReduction(p.Child, child, allowed); part != nil {
			return &ctl.Reduction{Group: part}
		}
	case "composite":
		parts := make([]*ctl.Reduction, len(p.Parts))
		hasKeys := false
		for i, child := range p.Parts {
			var bound *ctl.Reduction
			if binding != nil && i < len(binding.Parts) {
				bound = binding.Parts[i]
			}
			parts[i] = wireReduction(child, bound, allowed)
			hasKeys = hasKeys || parts[i] != nil
		}
		if hasKeys {
			return &ctl.Reduction{Parts: parts}
		}
	}
	return nil
}

type resultSnapshot int

func (b *resultSnapshot) freeze(a any, depth int) (any, error) {
	if depth >= 64 || *b <= 0 || controls.Missing(a) {
		return nil, fmt.Errorf("invalid aggregate result binding or limit exceeded")
	}
	*b--
	if f, ok := a.(interface {
		freezeResult(*resultSnapshot, int) (any, error)
	}); ok {
		return f.freezeResult(b, depth+1)
	}
	return a, nil // Leaf converters depend only on their static Go type.
}
func (a *orderedComposite) freezeResult(b *resultSnapshot, depth int) (any, error) {
	if len(a.Aggregators) > int(*b) {
		return nil, fmt.Errorf("aggregate binding limit exceeded")
	}
	copy := *a
	copy.Aggregators = make([]any, len(a.Aggregators))
	for i, child := range a.Aggregators {
		var err error
		if copy.Aggregators[i], err = b.freeze(child, depth); err != nil {
			return nil, err
		}
	}
	return &copy, nil
}
func (a *priorityAggregator[R]) freezeResult(b *resultSnapshot, depth int) (any, error) {
	child, err := b.freeze(a.Aggregator, depth)
	if err != nil {
		return nil, err
	}
	copy := *a
	copy.Aggregator = child.(Aggregator[R])
	return &copy, nil
}
func (a *groupByAggregatorImpl[G, T]) freezeResult(b *resultSnapshot, depth int) (any, error) {
	child, err := b.freeze(a.Agg, depth)
	if err != nil {
		return nil, err
	}
	copy := *a
	copy.Agg = child.(Aggregator[T])
	return &copy, nil
}
func (a *tupleAggregator[T]) freezeResult(b *resultSnapshot, depth int) (any, error) {
	child, err := b.freeze(a.Aggregator, depth)
	if err != nil {
		return nil, err
	}
	copy := *a
	copy.Aggregator = child.(Aggregator[T])
	return &copy, nil
}
func (a *topNAggregator[E, R]) freezeResult(*resultSnapshot, int) (any, error) {
	copy := *a
	return &copy, nil
}
func (a *queryRecorderAggregator[R]) freezeResult(*resultSnapshot, int) (any, error) {
	copy := *a
	return &copy, nil
}

func (a *similaritySearch) freezeResult(*resultSnapshot, int) (any, error) {
	copy := *a
	return &copy, nil
}
