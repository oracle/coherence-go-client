/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/pof"
	"github.com/oracle/coherence-go-client/v2/coherence/processors"
)

// ViewWriteResult describes a confirmed entry-side decision. Only members
// of the view at the time of the operation have PreviousPresent set.
// Previous may be nil for a member mapped to null.
type ViewWriteResult[V any] struct {
	Applied         bool
	PreviousPresent bool
	Previous        *V
}

// PutReturning is like Put but captures prior membership and value in the
// same invocation. A nonzero source default returns ErrGuardedExpiry.
func (w *WritableQueryCache[K, V]) PutReturning(ctx context.Context, key K, value V) (ViewWriteResult[V], error) {
	return w.PutReturningWithExpiry(ctx, key, value, w.view.bc.cacheOpts.DefaultExpiry)
}

// PutReturningWithExpiry accepts zero for ordinary server expiry. A
// nonzero expiry cannot be applied by the guarded processor.
func (w *WritableQueryCache[K, V]) PutReturningWithExpiry(ctx context.Context, key K, value V, ttl time.Duration) (ViewWriteResult[V], error) {
	if err := w.checkGuardedExpiry(ctx, &ttl); err != nil {
		return ViewWriteResult[V]{}, err
	}
	guard := w.putGuard()
	return w.returning(ctx, key, guard, processors.ConditionalPut[any](guard, value), w.existingOnly)
}

// RemoveReturning removes only an existing member, returning its prior value.
func (w *WritableQueryCache[K, V]) RemoveReturning(ctx context.Context, key K) (ViewWriteResult[V], error) {
	guard := filters.And(filters.Present(), w.view.predicate)
	return w.returning(ctx, key, guard, processors.ConditionalRemove(guard, false), true)
}

// PutReturning validates the proposal and returns only the prior in-view
// value. It requires a zero source default even without a key guard.
func (w *ProposedQueryCache[K, V]) PutReturning(ctx context.Context, key K, value V) (ViewWriteResult[V], error) {
	return w.PutReturningWithExpiry(ctx, key, value, w.writer.view.bc.cacheOpts.DefaultExpiry)
}

// PutReturningWithExpiry accepts only zero. Observing membership and
// replacing the value atomically requires an entry-side processor.
func (w *ProposedQueryCache[K, V]) PutReturningWithExpiry(ctx context.Context, key K, value V, ttl time.Duration) (ViewWriteResult[V], error) {
	if err := w.writer.checkGuardedExpiry(ctx, &ttl); err != nil {
		return ViewWriteResult[V]{}, err
	}
	frame, err := w.proposal(value)
	if err != nil {
		return ViewWriteResult[V]{}, err
	}
	operand := frozenViewOperand(w.writer.view.bc.format, frame)
	return w.writer.returning(ctx, key, w.guard, processors.ConditionalPut[any](w.guard, operand), false)
}

// RemoveReturning returns the prior mapping only if the full predicate matched.
func (w *ProposedQueryCache[K, V]) RemoveReturning(ctx context.Context, key K) (ViewWriteResult[V], error) {
	return w.writer.RemoveReturning(ctx, key)
}

func (w *WritableQueryCache[K, V]) checkGuardedExpiry(ctx context.Context, override *time.Duration) error {
	if _, err := w.view.admitWrite(ctx); err != nil {
		return err
	}
	ttl := w.view.bc.cacheOpts.DefaultExpiry
	if override != nil {
		ttl = *override
	}
	if err := checkCacheExpiry(singlePutExpiry(ttl)); err != nil {
		return err
	}
	if ttl != 0 {
		return ErrGuardedExpiry
	}
	return nil
}

func (w *WritableQueryCache[K, V]) returning(ctx context.Context, key K, guard filters.Filter, update processors.Processor, requireMember bool) (ViewWriteResult[V], error) {
	c := w.view
	generation, err := c.admitWrite(ctx)
	if err != nil {
		return ViewWriteResult[V]{}, err
	}
	// All observations precede the mutation under one entry lock. In particular,
	// a valid proposal can replace an excluded row without exposing its value.
	member := filters.And(filters.Present(), c.predicate)
	p := processors.Nop().When(member).
		AndThen(processors.ExtractWith(extractors.Identity[V]()).When(member)).
		AndThen(processors.Nop().When(guard)).AndThen(update)
	result, err := c.invokeOutcome(ctx, key, p, requireMember)
	if err != nil {
		generation.lost(err)
		return ViewWriteResult[V]{}, err
	}
	return result, nil
}

var errViewOutcome = errors.New("invalid returning view processor result")

// Keep each component framed until its destination type is known. Decoding
// the array through []any can lose JSON precision and POF type information.
func (c *ContinuousQueryCache[K, V]) invokeOutcome(ctx context.Context, key K, p processors.Processor, requireMember bool) (ViewWriteResult[V], error) {
	var fields [4][]byte
	if c.bc.format == "pof" {
		raw, err := Invoke[K, V, pof.RawValue](ctx, c.source, key, p)
		if err != nil {
			return ViewWriteResult[V]{}, err
		}
		if raw == nil {
			return ViewWriteResult[V]{}, errViewOutcome
		}
		fields, err = pofOutcomeFields(*raw)
		if err != nil {
			return ViewWriteResult[V]{}, err
		}
	} else {
		raw, err := Invoke[K, V, []json.RawMessage](ctx, c.source, key, p)
		if err != nil {
			return ViewWriteResult[V]{}, err
		}
		if raw == nil || len(*raw) != len(fields) {
			return ViewWriteResult[V]{}, errViewOutcome
		}
		for i, v := range *raw {
			fields[i] = append([]byte{jsonSerializationPrefix}, v...)
		}
	}
	return decodeOutcome(c.bc.session, c.bc.valueSerializer, fields, requireMember)
}

func pofOutcomeFields(raw pof.RawValue) ([4][]byte, error) {
	var fields [4][]byte
	// Java CompositeProcessor returns an Object[] (packed POF type -24).
	if b := raw.Bytes(); len(b) < 3 || b[1] != 0x57 || b[2] != byte(len(fields)) {
		return fields, errViewOutcome
	}
	for i := range fields {
		field, ok, err := raw.Property(int32(i))
		if err != nil || !ok {
			return fields, errViewOutcome
		}
		fields[i] = field.Bytes()
	}
	return fields, nil
}

func decodeOutcome[V any](s *Session, codec Serializer[V], fields [4][]byte, requireMember bool) (ViewWriteResult[V], error) {
	var zero ViewWriteResult[V]
	marker := processorDecoder[bool](s)
	var flags [4]bool
	for _, i := range []int{0, 2, 3} {
		flag, err := marker(fields[i])
		if err != nil || len(fields[i]) == 0 || (flag != nil && !*flag) {
			return zero, errViewOutcome
		}
		flags[i] = flag != nil
	}
	member, applied := flags[0], flags[2]
	if len(fields[1]) == 0 || flags[3] || (member && !applied) || (requireMember && applied != member) {
		return zero, errViewOutcome
	}
	if !member {
		if v, err := marker(fields[1]); err != nil || v != nil {
			return zero, errViewOutcome
		}
		return ViewWriteResult[V]{Applied: applied}, nil
	}
	previous, err := codec.Deserialize(fields[1])
	if err != nil {
		return zero, err
	}
	return ViewWriteResult[V]{Applied: true, PreviousPresent: true, Previous: previous}, nil
}
