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
	"iter"
	"reflect"

	"github.com/oracle/coherence-go-client/v2/coherence/extractors"
	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
	pb "github.com/oracle/coherence-go-client/v2/proto"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// QueryOrder specifies the server comparator for streams and ordered pages.
type QueryOrder struct{ comparator any }

// OrderBy asks the server to order a query using the supplied comparator.
func OrderBy[E any](comparator extractors.Comparator[E]) QueryOrder {
	if comparator == nil || reflect.ValueOf(comparator).Kind() == reflect.Pointer && reflect.ValueOf(comparator).IsNil() {
		return QueryOrder{}
	}
	return QueryOrder{comparator}
}

// StreamEntries returns a lazy iterator over matching entries.
// The value pointer is nil for a stored null. Pass nil to match all entries
// and optionally supply one OrderBy on gRPC. Break to cancel the request. A terminal
// error follows any successfully received rows.
func StreamEntries[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, order ...QueryOrder) iter.Seq2[Entry[K, *V], error] {
	return iterateQuery(ctx, source, pb1.NamedCacheRequestType_QueryEntries, predicate, order, func(k *K, v *V) Entry[K, *V] {
		return Entry[K, *V]{Key: *k, Value: v}
	})
}

// StreamKeys returns a lazy iterator over matching keys.
// Key queries are unordered. Pass nil to match all keys. Break to cancel.
func StreamKeys[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter) iter.Seq2[K, error] {
	return iterateQuery(ctx, source, pb1.NamedCacheRequestType_QueryKeys, predicate, nil, func(k *K, _ *V) K { return *k })
}

// StreamValues returns one value per received row, retaining duplicates and
// nil for stored nulls. Pass nil to match all values and optionally supply one
// OrderBy on gRPC. Break to cancel the request.
func StreamValues[K comparable, V any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, order ...QueryOrder) iter.Seq2[*V, error] {
	return iterateQuery(ctx, source, pb1.NamedCacheRequestType_QueryValues, predicate, order, func(_ *K, v *V) *V { return v })
}

// Always own a cancel function, even when the caller supplied a deadline.
func queryContext(ctx context.Context, s *Session) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return context.WithCancel(ctx)
	}
	return s.ensureContext(ctx)
}

func iterateQuery[K comparable, V, R any](parent context.Context, source NamedMap[K, V], kind pb1.NamedCacheRequestType, predicate filters.Filter, orders []QueryOrder, project func(*K, *V) R) iter.Seq2[R, error] {
	type result struct {
		value R
		err   error
	}
	var order any
	if len(orders) == 1 {
		order = orders[0].comparator
	}
	return func(yield func(R, error) bool) {
		var zero R
		if len(orders) > 0 && order == nil {
			yield(zero, errors.New("expected one non-nil query comparator"))
			return
		}
		bc := source.getBaseClient()
		ctx, cancel := queryContext(parent, bc.session)
		defer cancel()
		rows := filteredQuery(ctx, bc, kind, predicate, order, func(k *K, v *V, err error) result {
			if err != nil {
				return result{err: err}
			}
			return result{value: project(k, v)}
		})
		// A shared v1 writer may still be completing a different send.
		// Do not make a canceled caller wait for it to become available.
		for {
			select {
			case <-ctx.Done():
				yield(zero, context.Cause(ctx))
				return
			case r, ok := <-rows:
				if !ok {
					return
				}
				if err := context.Cause(ctx); err != nil {
					yield(zero, err)
					return
				}
				// A producer may have filled the channel before the caller
				// released this handle between two yields.
				if r.err == nil {
					if err := bc.handleError(); err != nil {
						yield(zero, err)
						return
					}
				}
				if !yield(r.value, r.err) || r.err != nil {
					return
				}
			}
		}
	}
}

// ValuesFilterWithComparator is the channel counterpart to StreamValues with
// OrderBy. Drain the channel or cancel ctx when stopping early.
func ValuesFilterWithComparator[K comparable, V, E any](ctx context.Context, source NamedMap[K, V], predicate filters.Filter, comparator extractors.Comparator[E]) <-chan *StreamedValue[V] {
	return executeValues(ctx, source.getBaseClient(), predicate, comparator)
}

func executeEntrySetFilter[K comparable, V, E any](ctx context.Context, bc *baseClient[K, V], predicate filters.Filter, comparator extractors.Comparator[E]) <-chan *StreamedEntry[K, V] {
	return filteredQuery(ctx, bc, pb1.NamedCacheRequestType_QueryEntries, predicate, comparator, makeStreamedEntry[K, V])
}

func executeKeySetFilter[K comparable, V any](ctx context.Context, bc *baseClient[K, V], predicate filters.Filter) <-chan *StreamedKey[K] {
	return filteredQuery(ctx, bc, pb1.NamedCacheRequestType_QueryKeys, predicate, nil, func(k *K, _ *V, err error) *StreamedKey[K] {
		if err != nil {
			return &StreamedKey[K]{Err: err}
		}
		return &StreamedKey[K]{Key: *k}
	})
}

func executeValues[K comparable, V, E any](ctx context.Context, bc *baseClient[K, V], predicate filters.Filter, comparator extractors.Comparator[E]) <-chan *StreamedValue[V] {
	return filteredQuery(ctx, bc, pb1.NamedCacheRequestType_QueryValues, predicate, comparator, func(_ *K, v *V, err error) *StreamedValue[V] {
		if err != nil {
			return &StreamedValue[V]{Err: err}
		}
		if v == nil {
			return &StreamedValue[V]{IsValueEmpty: true}
		}
		return &StreamedValue[V]{Value: *v}
	})
}

// Legacy channels and iterators share one deadline, one buffered row, and a
// request-specific cancellation path. Never decode a null as a missing key.
func filteredQuery[K comparable, V, R any](ctx context.Context, bc *baseClient[K, V], kind pb1.NamedCacheRequestType, predicate filters.Filter, comparator any, row func(*K, *V, error) R) <-chan R {
	return filteredQueryFrames(ctx, bc, kind, predicate, comparator, row, nil)
}

func (bc *baseClient[K, V]) freezeQueryFilter(predicate filters.Filter) ([]byte, *bulkRows[K], bool, error) {
	if predicate == nil {
		predicate = filters.Always()
	}
	partitionScoped, err := filters.QueryScope(predicate)
	if err != nil {
		return nil, nil, false, err
	}
	// POF records exact typed key frames while encoding. JSON derives the
	// selection from final bytes, including custom filter encoders. Neither
	// path runs application key marshalers again to reconstruct the request.
	var selected *bulkRows[K]
	if sel, ok := predicate.(interface {
		WithQueryKeys(ctl.KeySet) filters.Filter
	}); ok && bc.format == "pof" {
		selected = &bulkRows[K]{keys: bc.keySerializer, ids: make(encodedKeySet), explicit: true}
		predicate = sel.WithQueryKeys(ctl.KeySet(selected.ids))
	}
	filter, scope, err := bc.session.encodeQueryControl(predicate)
	if err != nil {
		return nil, nil, false, err
	}
	if bc.format != "pof" {
		partitionScoped = scope.PartitionScoped
		if scope.Keys != nil {
			selected = &bulkRows[K]{keys: bc.keySerializer, ids: encodedKeySet(scope.Keys), explicit: true}
		}
	}
	return filter, selected, partitionScoped, nil
}

// admit runs on the producer before decoding each accepted value. An error
// terminates just this request. The buffers are valid only during the call.
func filteredQueryFrames[K comparable, V, R any](ctx context.Context, bc *baseClient[K, V], kind pb1.NamedCacheRequestType, predicate filters.Filter, comparator any, row func(*K, *V, error) R, admit func([]byte, []byte) error) <-chan R {
	if err := context.Cause(ctx); err != nil {
		return failedStream(row(nil, nil, err))
	}
	filter, selected, partitionScoped, err := bc.freezeQueryFilter(predicate)
	if err != nil {
		return failedStream(row(nil, nil, err))
	}
	var order []byte
	if comparator != nil {
		if order, err = bc.session.encodeControlAs(comparator, "comparator"); err != nil {
			return failedStream(row(nil, nil, err))
		}
	}
	out := make(chan R, 1)
	if selected != nil && len(selected.ids) == 0 {
		close(out)
		return out
	}
	ctx, cancel := bc.session.ensureContext(ctx)
	go func() {
		defer close(out)
		if cancel != nil {
			defer cancel()
		}
		if err := bc.ensureEntryConnection(ctx); err != nil {
			sendQueryError(ctx, out, err, func(e error) R { return row(nil, nil, e) })
			return
		}
		// v0 may send the same entry repeatedly for a partition-scoped query.
		// Keep the key until after de-duplication, including for values:
		// distinct keys can have identical (or null) values.
		wireKind := kind
		var seen map[string]struct{}
		if partitionScoped && bc.getProtocolVersion() == 0 {
			seen = make(map[string]struct{})
		}
		if (selected != nil || seen != nil) && kind == pb1.NamedCacheRequestType_QueryValues {
			wireKind = pb1.NamedCacheRequestType_QueryEntries
		}
		emit := func(k, v []byte) error {
			if seen != nil {
				if len(k) == 0 {
					return errors.New("missing partition-scoped query key")
				}
				if _, ok := seen[string(k)]; ok {
					return context.Cause(ctx)
				}
				seen[string(k)] = struct{}{}
			}
			var key *K
			var value *V
			var err error
			if selected != nil {
				if key, err = selected.decode(k); err != nil {
					return err
				}
			} else if kind != pb1.NamedCacheRequestType_QueryValues || bc.extend != nil {
				if key, err = bc.keySerializer.Deserialize(k); err != nil {
					return err
				}
				if key == nil {
					return errors.New("missing query key")
				}
			}
			if kind != pb1.NamedCacheRequestType_QueryKeys {
				if len(v) == 0 {
					return errors.New("missing query value")
				}
				if admit != nil {
					if err = admit(k, v); err != nil {
						return err
					}
				}
				if value, err = bc.valueSerializer.Deserialize(v); err != nil {
					return err
				}
			}
			select {
			case out <- row(key, value, nil):
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
		var err error
		if bc.extend != nil && wireKind == pb1.NamedCacheRequestType_QueryKeys && len(order) == 0 {
			err = extendError(bc.extend.Query(ctx, filter, true, emit))
		} else if wireKind == pb1.NamedCacheRequestType_QueryEntries || bc.extend != nil {
			err = bc.queryEntries(ctx, filter, order, emit)
		} else {
			err = bc.queryScalar(ctx, bc.session.v1StreamManagerCache, wireKind, filter, order, emit)
		}
		if err != nil {
			sendQueryError(ctx, out, err, func(e error) R { return row(nil, nil, e) })
		}
	}()
	return out
}

func sendEntryError[K comparable, V any](ctx context.Context, out chan *StreamedEntry[K, V], err error) {
	sendQueryError(ctx, out, err, func(e error) *StreamedEntry[K, V] { return &StreamedEntry[K, V]{Err: e} })
}

// Preserve the pending row on an ordinary error. Cancellation allows the
// sole producer to replace it and finish even if the caller stopped reading.
func sendQueryError[R any](ctx context.Context, out chan R, err error, failure func(error) R) {
	if context.Cause(ctx) == nil {
		select {
		case out <- failure(err):
			return
		case <-ctx.Done():
		}
	}
	select {
	case <-out:
	default:
	}
	// A canceled invocation may already have changed storage. Preserve
	// its dispatch evidence when replacing the last buffered row.
	if errors.Is(err, ErrUncertainMutation) {
		out <- failure(withRPCCause(ctx, err))
		return
	}
	out <- failure(context.Cause(ctx))
}

func (bc *baseClient[K, V]) queryScalar(ctx context.Context, manager *streamManagerV1, kind pb1.NamedCacheRequestType, filter, order []byte, emit func([]byte, []byte) error) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	keys := kind == pb1.NamedCacheRequestType_QueryKeys
	deliver := func(data []byte) error {
		if keys {
			return emit(data, nil)
		}
		return emit(nil, data)
	}
	if bc.getProtocolVersion() > 0 {
		var req *cacheRequest
		var err error
		if keys {
			req, err = manager.newKeySetRequest(bc.name, filter)
		} else {
			req, err = manager.newValuesFilterRequest(bc.name, filter, order)
		}
		if err != nil {
			return err
		}
		return manager.streamResponses(ctx, req, kind, func(resp *pb1.NamedCacheResponse) error {
			if resp.GetMessage() == nil {
				return fmt.Errorf("missing %s response", kind)
			}
			data, err := unwrapBytes(resp.Message)
			if err != nil {
				return err
			}
			return deliver(*data)
		})
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var stream interface {
		Recv() (*wrapperspb.BytesValue, error)
	}
	var err error
	if keys {
		stream, err = bc.client.KeySet(ctx, &pb.KeySetRequest{Cache: bc.name, Scope: bc.sessionOpts.Scope, Format: bc.format, Filter: filter})
	} else {
		stream, err = bc.client.Values(ctx, &pb.ValuesRequest{Cache: bc.name, Scope: bc.sessionOpts.Scope, Format: bc.format, Filter: filter, Comparator: order})
	}
	if err != nil {
		return err
	}
	for {
		value, err := stream.Recv()
		if err == io.EOF {
			return context.Cause(ctx)
		}
		if err != nil {
			return err
		}
		if err = deliver(value.Value); err != nil {
			return err
		}
	}
}
