/*
 * Copyright (c) 2026 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
)

// ErrViewProposal identifies a proposed value outside the writable view.
// No member of the batch has been dispatched.
var ErrViewProposal = errors.New("proposed value does not match the view")

// ProposedQueryCache admits puts according to the proposed entry. A nonzero
// expiry is available only when admission depends entirely on the proposal.
type ProposedQueryCache[K comparable, V any] struct {
	writer      *WritableQueryCache[K, V]
	guard       *viewPredicate
	accept      func(V) bool
	acceptFrame func([]byte) bool
	unguarded   bool
}

// NewProposedQueryCache permits missing, null and excluded entries to
// enter the view and matching entries to be replaced. The proposed value
// must satisfy scalar identity comparisons (equal, unequal, ordered,
// between, In, or Or/Any of simple comparisons), optionally conjoined with key predicates. The key condition
// executes at the entry during each put. There is no test of the previous
// value and no compare-and-set guarantee. Use NewUpdatingQueryCache for
// the separate policy that tests the current entry.
func NewProposedQueryCache[K comparable, V int32 | string](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, options ...ViewOption) (*ProposedQueryCache[K, V], error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if source == nil {
		return nil, errors.New("a proposed-value view requires a source")
	}
	keys, accept, err := filters.SplitProposal[V](predicate)
	if err != nil {
		return nil, err
	}
	return openProposal(ctx, source, predicate, keys, accept, nil, options...)
}

// NewProposedRecordQueryCache checks the exact serialized candidate before
// dispatch. Use direct JSON string or int32 fields, or direct typed Pof
// indexes (string, int32, int64) on POF storage. V must be a struct.
// Each comparison requires a present, non-null field. Combine comparisons
// and optional server key guards using And, All or Between.
func NewProposedRecordQueryCache[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, options ...ViewOption) (*ProposedQueryCache[K, V], error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if source == nil {
		return nil, errors.New("a proposed record view requires a source")
	}
	keys, accept, err := filters.SplitRecordProposal[V](predicate, source.getBaseClient().format)
	if err != nil {
		return nil, err
	}
	return openProposal(ctx, source, predicate, keys, nil, accept, options...)
}

func openProposal[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate, keys filters.Filter, accept func(V) bool, acceptFrame func([]byte) bool, options ...ViewOption) (*ProposedQueryCache[K, V], error) {
	guard, err := source.getBaseClient().session.freezePredicate(keys)
	if err != nil {
		return nil, err
	}
	view, err := NewContinuousQueryCache(ctx, source, predicate, options...)
	if err != nil {
		return nil, err
	}
	return &ProposedQueryCache[K, V]{writer: &WritableQueryCache[K, V]{view: view}, guard: guard, accept: accept, acceptFrame: acceptFrame, unguarded: reflect.TypeOf(keys) == reflect.TypeOf(filters.Always())}, nil
}

// View returns the committed, read-only source image.
func (w *ProposedQueryCache[K, V]) View() *ContinuousQueryCache[K, V] { return w.writer.View() }

// Close withdraws this view. The caller retains the backing map.
func (w *ProposedQueryCache[K, V]) Close() { w.writer.Close() }

// Remove only removes a present entry that currently matches the full predicate.
func (w *ProposedQueryCache[K, V]) Remove(ctx context.Context, key K) (bool, error) {
	return w.writer.Remove(ctx, key)
}

// Put returns ErrViewProposal for an excluded value and false with no
// error when the server rejects the key. A lost reply can follow a commit.
func (w *ProposedQueryCache[K, V]) Put(ctx context.Context, key K, value V) (bool, error) {
	applied, err := w.PutAll(ctx, []Entry[K, V]{{Key: key, Value: value}})
	return len(applied) == 1 && applied[0], err
}

// ErrGuardedExpiry indicates that the entry-side processor cannot set an
// explicit expiry atomically with its key check.
var ErrGuardedExpiry = errors.New("a guarded view processor cannot set a nonzero expiry")

// PutWithExpiry overrides the handle default. Zero selects ordinary server
// expiry. Use ExpiryNever for no expiry. A nonzero TTL requires a pure
// proposed-value predicate and is sent in a single Put.
func (w *ProposedQueryCache[K, V]) PutWithExpiry(ctx context.Context, key K, value V, ttl time.Duration) (bool, error) {
	applied, err := w.put(ctx, []Entry[K, V]{{Key: key, Value: value}}, singlePutExpiry(ttl))
	return len(applied) == 1 && applied[0], err
}

// PutAll validates every value and prepares every write before dispatch.
// Puts inherit the source handle's default expiry. A nonzero default cannot
// be combined with an entry-side key check. On failure only the confirmed
// prefix is returned. There is no rollback or automatic retry.
func (w *ProposedQueryCache[K, V]) PutAll(ctx context.Context, entries []Entry[K, V]) ([]bool, error) {
	return w.put(ctx, entries, singlePutExpiry(w.writer.view.bc.cacheOpts.DefaultExpiry))
}

func (w *ProposedQueryCache[K, V]) put(ctx context.Context, entries []Entry[K, V], ttl time.Duration) ([]bool, error) {
	if _, err := w.writer.view.admitWrite(ctx); err != nil {
		return nil, err
	}
	if err := checkCacheExpiry(ttl); err != nil {
		return nil, err
	}
	if ttl != 0 && !w.unguarded {
		return nil, ErrGuardedExpiry
	}
	// Freeze the exact operands before any key marshaler or RPC runs.
	batch := make([]Entry[K, V], len(entries))
	frames := make([][]byte, len(entries))
	for i, row := range entries {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		frame, err := w.proposal(row.Value)
		if err != nil {
			return nil, fmt.Errorf("%w at index %d", err, i)
		}
		frames[i] = frame
		batch[i] = row
	}
	return w.writer.putAll(ctx, batch, w.guard, frames, ttl)
}

func (w *ProposedQueryCache[K, V]) proposal(value V) ([]byte, error) {
	if w.accept != nil && !w.accept(value) {
		return nil, ErrViewProposal
	}
	frame, err := w.writer.view.bc.valueSerializer.Serialize(value)
	if err != nil {
		return nil, err
	}
	if w.acceptFrame != nil && !w.acceptFrame(frame) {
		return nil, ErrViewProposal
	}
	return frame, nil
}
