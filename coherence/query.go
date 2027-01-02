/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

func (m *streamManagerV1) queryEntries(ctx context.Context, name string, filter, comparator []byte, emit func([]byte, []byte) error) error {
	req, err := m.newEntrySetRequest(name, filter, comparator)
	if err != nil {
		return err
	}
	return m.streamEntries(ctx, req, pb1.NamedCacheRequestType_QueryEntries, emit)
}

// Invoke can omit a row. Validate a returned pair before decoding. Wait for
// the matching Complete before returning a provisional value and canceling
// the request context. Late responses after cancellation use the same safe
// route retirement as entry queries.
func (m *streamManagerV1) invokeOne(ctx context.Context, name string, key, processor []byte) ([]byte, bool, error) {
	req, err := m.newInvokeRequest(name, processor, ensureKeysOrFilterGrpcV1([][]byte{key}, nil))
	if err != nil {
		return nil, false, err
	}
	var result []byte
	received := false
	err = m.streamEntries(ctx, req, pb1.NamedCacheRequestType_Invoke, func(k, v []byte) error {
		if received {
			return errors.New("multiple results for single-key invocation")
		}
		if err := validateInvokeKey(m.session.sessOpts.Format, key, k); err != nil {
			return err
		}
		result, received = v, true
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return result, received, nil
}

func (m *streamManagerV1) streamEntries(ctx context.Context, req *cacheRequest, kind pb1.NamedCacheRequestType, emit func([]byte, []byte) error) error {
	return m.streamResponses(ctx, req, kind, func(resp *pb1.NamedCacheResponse) error {
		if resp.GetMessage() == nil {
			return fmt.Errorf("missing %s response", kind)
		}
		k, v, err := unwrapBinaryKeyAndValue(resp.Message)
		if err != nil {
			return err
		}
		return emit(*k, *v)
	})
}

func (m *streamManagerV1) streamResponses(ctx context.Context, req *cacheRequest, kind pb1.NamedCacheRequestType, emit func(*pb1.NamedCacheResponse) error) (err error) {
	route, err := m.submitRequest(ctx, req, kind)
	if err != nil {
		return err
	}
	defer m.cleanupRequest(req.Id)
	defer func() { err = req.mutation.finish(err) }()
	for {
		row, err := route.next(ctx, kind)
		if err != nil || row == nil {
			return err
		}
		if row.Type != pb1.ResponseType_Message {
			return fmt.Errorf("invalid %s response", kind)
		}
		// Java omits the cache ID on some ordinary responses.
		// EnsureCache assigns the ID and is validated at completion.
		if id := row.CacheId; kind != pb1.NamedCacheRequestType_EnsureCache && id != 0 && id != req.cacheID {
			return fmt.Errorf("unexpected cache ID %d in %s response (want %d)", id, kind, req.cacheID)
		}
		if err := emit(row); err != nil {
			return err
		}
	}
}

func (bc *baseClient[K, V]) queryEntries(ctx context.Context, filter, comparator []byte, emit func([]byte, []byte) error) error {
	if bc.extend != nil {
		if len(comparator) != 0 {
			return ErrUnsupportedOperation
		}
		return extendError(bc.extend.Query(ctx, filter, false, emit))
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if bc.getProtocolVersion() > 0 {
		return bc.session.v1StreamManagerCache.queryEntries(ctx, bc.name, filter, comparator, emit)
	}
	// Cancel the individual v0 RPC even when the parent already has a deadline.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	client, err := bc.client.EntrySet(ctx, &pb.EntrySetRequest{Cache: bc.name, Filter: filter, Comparator: comparator, Scope: bc.sessionOpts.Scope, Format: bc.format})
	if err != nil {
		return err
	}
	for {
		entry, err := client.Recv()
		if err == io.EOF {
			return context.Cause(ctx)
		}
		if err != nil {
			return err
		}
		if err = emit(entry.Key, entry.Value); err != nil {
			return err
		}
	}
}

// ReconcileEntries returns the requested keys that currently satisfy predicate
// on the server. A missing key, an expired entry and a non-matching value are
// all absent from the result. Use the map's presence flag to distinguish them
// from matching zero or null values. A mapped null has the zero value of V.
// Use ReconcileRows when null and zero must remain distinct.
//
// All batches share one deadline. An error discards every batch. The result
// is not an atomic snapshot across keys or concurrent changes.
func ReconcileEntries[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, keys []K) (map[K]V, error) {
	rows, err := ReconcileRows(ctx, source, predicate, keys)
	if err != nil {
		return nil, err
	}
	result := make(map[K]V, len(rows))
	for _, r := range rows {
		var value V
		if r.Value != nil {
			value = *r.Value
		}
		result[r.Key] = value
	}
	return result, nil
}

// ReconcileRows reads matching entries from the server in first-request order.
// Duplicate keys coalesce by serialized identity. A matching null has a nil
// Value. Missing, expired and excluded keys have no row. A nil predicate
// matches all entries. No near cache is consulted or populated.
//
// All batches share one deadline. An error discards every batch. Concurrent
// changes can be observed between reads.
func ReconcileRows[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, keys []K) ([]Entry[K, *V], error) {
	bc := source.getBaseClient()
	ctx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	switch predicate.(type) {
	case *filters.MapEventFilter, filters.MapEventFilter:
		return nil, errors.New("expected a value predicate, got MapEventFilter")
	}
	if filters.IsQueryOnly(predicate) || filters.IsEventSelector(predicate) {
		return nil, errors.New("expected a value predicate without key restrictions")
	}
	if predicate == nil {
		predicate = filters.Always()
	}
	plan, err := bc.reconciliationKeys(ctx, keys)
	if err != nil {
		return nil, err
	}
	if len(plan.order) == 0 {
		return nil, nil
	}
	frozen, err := bc.session.freezePredicate(predicate)
	if err != nil {
		return nil, err
	}
	return bc.reconcileRows(ctx, frozen, plan)
}

// The one-shot and generation-fenced APIs share validation and staging.
func (bc *baseClient[K, V]) reconcileRows(ctx context.Context, predicate *viewPredicate, plan *repairPlan[K]) ([]Entry[K, *V], error) {
	if err := bc.ensureEntryConnection(ctx); err != nil {
		return nil, err
	}
	values := make(map[string]*V, len(plan.order))
	err := bc.readRepairs(ctx, predicate, plan, func(ctx context.Context, frame []byte, emit func([]byte, []byte) error) error {
		return bc.queryEntries(ctx, frame, nil, emit)
	}, func(raw string, data []byte) error {
		v, err := bc.valueSerializer.Deserialize(data)
		if err == nil {
			values[raw] = v
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	rows := make([]Entry[K, *V], 0, len(values))
	for _, raw := range plan.order {
		if v, ok := values[raw]; ok {
			rows = append(rows, Entry[K, *V]{Key: plan.want[raw], Value: v})
		}
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	return rows, nil
}

type repairPlan[K comparable] struct {
	keysOnly bool
	want     map[string]K
	order    []string
	restrict bool
}

func (bc *baseClient[K, V]) reconciliationKeys(ctx context.Context, keys []K) (*repairPlan[K], error) {
	plan := &repairPlan[K]{want: make(map[string]K, len(keys)), order: make([]string, 0, len(keys)), restrict: true}
	for _, key := range keys {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		data, err := bc.keySerializer.Serialize(key)
		if err != nil {
			return nil, err
		}
		decoded, err := bc.keySerializer.Deserialize(data)
		if err != nil {
			return nil, err
		}
		if decoded == nil || !reflect.ValueOf(key).Comparable() || *decoded != key {
			return nil, fmt.Errorf("unstable reconciliation key %T", key)
		}
		if existing, ok := plan.want[string(data)]; ok {
			if existing != key {
				return nil, errors.New("ambiguous reconciliation key")
			}
			continue
		}
		raw := string(data)
		plan.want[raw] = key
		plan.order = append(plan.order, raw)
		// POF carries the canonical root of every supported key. JSON only
		// carries a subset reliably inside a filter.
		if bc.format == "pof" {
			continue
		}
		switch any(key).(type) {
		case string, bool, int32:
		default:
			plan.restrict = false
		}
	}

	return plan, nil
}

// readRepairs uses one filtered scan only when a key cannot be expressed
// in a restriction. A failed or malformed response never triggers a scan.
// Callers stage the answers privately until every chunk has succeeded.
func (bc *baseClient[K, V]) readRepairs(ctx context.Context, predicate *viewPredicate,
	plan *repairPlan[K],
	query func(context.Context, []byte, func([]byte, []byte) error) error,
	stage func(string, []byte) error) error {
	const batchSize = 256
	order := plan.order
	for len(order) > 0 {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		n := len(order)
		frame := predicate.frame
		if plan.restrict {
			n = min(n, batchSize)
			keys := make([]K, n)
			for i, raw := range order[:n] {
				keys[i] = plan.want[raw]
			}
			var err error
			frame, _, err = bc.session.encodeQueryControl(filters.InKeySet(predicate, keys...))
			if err != nil {
				return err
			}
		}
		// Scope validation to this request, even if another chunk of the
		// same repair also contains dirty keys.
		pending := make(map[string]bool, n)
		for _, raw := range order[:n] {
			pending[raw] = true
		}
		err := query(ctx, frame, func(k, v []byte) error {
			if err := context.Cause(ctx); err != nil {
				return err
			}
			if len(k) == 0 || (!plan.keysOnly && len(v) == 0) {
				return errors.New("missing reconciliation key or value")
			}
			_, raw, err := bc.viewKey(string(k))
			if err != nil {
				return err
			}
			unseen, ok := pending[raw]
			if !ok {
				if plan.restrict {
					return errors.New("unexpected key in restricted query")
				}
				return nil
			}
			if !unseen {
				return errors.New("duplicate reconciliation key")
			}
			pending[raw] = false
			return stage(raw, v)
		})
		if err != nil {
			return err
		}
		order = order[n:]
	}
	return context.Cause(ctx)
}
