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
	"io"
	"reflect"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

// One request owns its response route for the lifetime of the original stream.
// A late result can be discarded without stopping other requests or listeners.
type entryQuery struct {
	ctx    context.Context
	done   chan struct{}
	stream *listenerStream
}

func (m *streamManagerV1) queryEntries(ctx context.Context, name string, filter, comparator []byte, emit func([]byte, []byte) error) error {
	req, err := m.newEntrySetRequest(name, filter, comparator)
	if err != nil {
		return err
	}
	return m.streamEntries(ctx, req, pb1.NamedCacheRequestType_QueryEntries, emit)
}

// Invoke returns a streamed key/value pair even for a single key. Wait for
// the matching Complete before returning a provisional value and canceling
// the request context. Late responses after cancellation use the same safe
// route retirement as entry queries.
func (m *streamManagerV1) invokeOne(ctx context.Context, name string, key, processor []byte) ([]byte, error) {
	req, err := m.newInvokeRequest(name, processor, ensureKeysOrFilterGrpcV1([][]byte{key}, nil))
	if err != nil {
		return nil, err
	}
	var result []byte
	received := false
	err = m.streamEntries(ctx, req, pb1.NamedCacheRequestType_Invoke, func(_, v []byte) error {
		if received {
			return errors.New("multiple results for single-key invocation")
		}
		result, received = v, true
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (m *streamManagerV1) streamEntries(ctx context.Context, req *pb1.ProxyRequest, kind pb1.NamedCacheRequestType, emit func([]byte, []byte) error) error {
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

func (m *streamManagerV1) streamResponses(ctx context.Context, req *pb1.ProxyRequest, kind pb1.NamedCacheRequestType, emit func(*pb1.NamedCacheResponse) error) error {
	query := &entryQuery{ctx: ctx, done: make(chan struct{})}
	route, err := m.submit(req, kind, query)
	if err != nil {
		return err
	}
	defer func() {
		close(query.done)
		m.mutex.Lock()
		delete(m.requests, req.Id)
		m.mutex.Unlock()
	}()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-query.stream.done:
			return fmt.Errorf("%s interrupted before completion: %w", kind, query.stream.err)
		case resp := <-route.ch:
			if resp.err != nil {
				return fmt.Errorf(errorFormat, *resp.err)
			}
			if resp.complete {
				return ctx.Err()
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := emit(resp.namedCacheResponse); err != nil {
				return err
			}
		}
	}
}

func (bc *baseClient[K, V]) queryEntries(ctx context.Context, filter, comparator []byte, emit func([]byte, []byte) error) error {
	if err := ctx.Err(); err != nil {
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
			return ctx.Err()
		}
		if err != nil {
			return err
		}
		if err = emit(entry.Key, entry.Value); err != nil {
			return err
		}
	}
}

func executeEntrySetFilter[K comparable, V any, E any](ctx context.Context, bc *baseClient[K, V], predicate filters.Filter, comparator extractors.Comparator[E]) <-chan *StreamedEntry[K, V] {
	if err := ctx.Err(); err != nil {
		return failedStream(&StreamedEntry[K, V]{Err: err})
	}
	if predicate == nil {
		predicate = filters.Always()
	}
	filter, err := bc.session.serializeControl(predicate)
	if err != nil {
		return failedStream(&StreamedEntry[K, V]{Err: err})
	}
	var order []byte
	if comparator != nil {
		if order, err = bc.session.serializeControl(comparator); err != nil {
			return failedStream(&StreamedEntry[K, V]{Err: err})
		}
	}

	ctx, cancel := bc.session.ensureContext(ctx)
	if err := bc.ensureClientConnectionContext(ctx); err != nil {
		if cancel != nil {
			cancel()
		}
		return failedStream(&StreamedEntry[K, V]{Err: err})
	}
	out := make(chan *StreamedEntry[K, V], 1)
	go func() {
		defer close(out)
		if cancel != nil {
			defer cancel()
		}
		err := bc.queryEntries(ctx, filter, order, func(k, v []byte) error {
			if len(v) == 0 {
				return errors.New("missing entry query value")
			}
			key, err := bc.keySerializer.Deserialize(k)
			if err != nil {
				return err
			}
			if key == nil {
				return errors.New("missing entry query key")
			}
			value, err := bc.valueSerializer.Deserialize(v)
			if err != nil {
				return err
			}
			select {
			case out <- makeStreamedEntry(key, value, nil):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err != nil {
			sendEntryError(ctx, out, err)
		}
	}()
	return out
}

func sendEntryError[K comparable, V any](ctx context.Context, out chan *StreamedEntry[K, V], err error) {
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	select {
	case out <- &StreamedEntry[K, V]{Err: err}:
		return
	case <-ctx.Done():
		// The sole producer replaces a pending row with a terminal
		// error. Never strand a sender if the consumer walked away.
		select {
		case <-out:
		default:
		}
		out <- &StreamedEntry[K, V]{Err: ctx.Err()}
	}
}

// ReconcileEntries returns the requested keys that currently satisfy predicate
// on the server. A missing key, an expired entry and a non-matching value are
// all absent from the result. Use the map's presence flag to distinguish them
// from matching zero or null values. No near cache is consulted or populated.
//
// All batches share one deadline. An error discards every batch. The result
// is not an atomic snapshot across keys or concurrent changes.
func ReconcileEntries[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, keys []K) (map[K]V, error) {
	bc := source.getBaseClient()
	ctx, cancel := bc.session.ensureContext(ctx)
	if cancel != nil {
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch predicate.(type) {
	case *filters.MapEventFilter, filters.MapEventFilter:
		return nil, errors.New("expected a value predicate, got MapEventFilter")
	}
	if filters.IsQueryOnly(predicate) {
		return nil, errors.New("expected a value predicate, got InKeySetFilter")
	}
	if predicate == nil {
		predicate = filters.Always()
	}
	want, unique, restrict, err := bc.reconciliationKeys(ctx, keys)
	if err != nil {
		return nil, err
	}
	if len(unique) > 0 {
		if err := bc.ensureClientConnectionContext(ctx); err != nil {
			return nil, err
		}
	}
	result := make(map[K]V, len(unique))
	collect := func(k, v []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return bc.collectMatch(want, result, k, v)
	}
	const batchSize = 256
	for len(unique) > 0 {
		filter := predicate
		if restrict {
			n := min(len(unique), batchSize)
			filter = filters.InKeySet(predicate, unique[:n]...)
			unique = unique[n:]
		} else {
			unique = nil
		}
		data, err := bc.session.serializeControl(filter)
		if err != nil {
			return nil, err
		}
		if err = bc.queryEntries(ctx, data, nil, collect); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func (bc *baseClient[K, V]) reconciliationKeys(ctx context.Context, keys []K) (map[string]K, []K, bool, error) {
	want := make(map[string]K, len(keys))
	unique := make([]K, 0, len(keys))
	restrict := true
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, err
		}
		data, err := bc.keySerializer.Serialize(key)
		if err != nil {
			return nil, nil, false, err
		}
		decoded, err := bc.keySerializer.Deserialize(data)
		if err != nil {
			return nil, nil, false, err
		}
		if decoded == nil || !reflect.ValueOf(key).Comparable() || *decoded != key {
			return nil, nil, false, fmt.Errorf("unstable reconciliation key %T", key)
		}
		if existing, ok := want[string(data)]; ok {
			if existing != key {
				return nil, nil, false, errors.New("ambiguous reconciliation key")
			}
			continue
		}
		want[string(data)] = key
		unique = append(unique, key)
		// POF carries the canonical root of every supported key. JSON only
		// carries a subset reliably inside a filter.
		if bc.format == "pof" {
			continue
		}
		switch any(key).(type) {
		case string, bool, int32:
		default:
			restrict = false
		}
	}

	return want, unique, restrict, nil
}

func (bc *baseClient[K, V]) collectMatch(want map[string]K, result map[K]V, k, v []byte) error {
	if len(k) == 0 || len(v) == 0 {
		return errors.New("missing reconciliation key or value")
	}
	if bc.format == "json" {
		// The Java and Go JSON writers can escape the same string differently.
		decoded, err := bc.keySerializer.Deserialize(k)
		if err != nil {
			return err
		}
		if decoded == nil {
			return errors.New("null reconciliation key")
		}
		k, err = bc.keySerializer.Serialize(*decoded)
		if err != nil {
			return err
		}
	}
	key, ok := want[string(k)]
	if !ok {
		return nil
	}
	value, err := bc.valueSerializer.Deserialize(v)
	if err != nil {
		return err
	}
	var matched V
	if value != nil {
		matched = *value
	}
	result[key] = matched
	return nil
}
