/*
 * Copyright (c) 2022, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"io"
	"iter"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	pb "github.com/oracle/coherence-go-client/v2/proto"
)

// ErrDone is retained for compatibility. Paged iterators end by exhaustion.
var ErrDone = errors.New("iterator done")

// PagedKeys iterates over the keys of a map or cache, requesting pages on
// demand. Break the range to stop. One deadline covers the whole iteration.
// An error follows any successfully received rows and ends the iteration.
func PagedKeys[K comparable, V any](ctx context.Context, source NamedMap[K, V]) iter.Seq2[K, error] {
	return pagedQuery(ctx, source, true, func(k *K, _ *V) K { return *k })
}

// PagedEntries iterates over entries using the same paging and cancellation
// rules as [PagedKeys]. A nil value pointer represents a stored null.
func PagedEntries[K comparable, V any](ctx context.Context, source NamedMap[K, V]) iter.Seq2[Entry[K, *V], error] {
	return pagedQuery(ctx, source, false, func(k *K, v *V) Entry[K, *V] { return Entry[K, *V]{Key: *k, Value: v} })
}

// PagedValues iterates over values using the same paging and cancellation
// rules as [PagedKeys]. Equal values are repeated and a stored null yields nil.
func PagedValues[K comparable, V any](ctx context.Context, source NamedMap[K, V]) iter.Seq2[*V, error] {
	return pagedQuery(ctx, source, false, func(_ *K, v *V) *V { return v })
}

func pagedQuery[K comparable, V, R any](parent context.Context, source NamedMap[K, V], keysOnly bool, project func(*K, *V) R) iter.Seq2[R, error] {
	return func(yield func(R, error) bool) {
		bc := source.getBaseClient()
		ctx, cancel := queryContext(parent, bc.session)
		defer cancel()
		err := bc.walkPages(ctx, keysOnly, func(k *K, v *V) bool { return yield(project(k, v), nil) })
		if err != nil {
			var zero R
			yield(zero, err)
		}
	}
}

// Legacy channel consumers signal early exit by canceling their context.
// Reserve a slot so cancellation can replace a pending row with the error
// and terminate the producer even when the consumer never reads again.
func pageChannel[K comparable, V, R any](parent context.Context, bc *baseClient[K, V], keysOnly bool, project func(*K, *V, error) R) <-chan R {
	ctx, cancel := queryContext(parent, bc.session)
	out := make(chan R, 1)
	go func() {
		defer close(out)
		defer cancel()
		err := bc.walkPages(ctx, keysOnly, func(k *K, v *V) bool {
			select {
			case out <- project(k, v, nil):
				return true
			case <-ctx.Done():
				return false
			}
		})
		if err == nil {
			err = context.Cause(ctx)
		}
		if err != nil {
			sendQueryError(ctx, out, err, func(e error) R { return project(nil, nil, e) })
		}
	}()
	return out
}

func executeKeySet[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) <-chan *StreamedKey[K] {
	return pageChannel(ctx, bc, true, func(k *K, _ *V, err error) *StreamedKey[K] {
		if err != nil {
			return &StreamedKey[K]{Err: err}
		}
		return &StreamedKey[K]{Key: *k}
	})
}

func executeEntrySet[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) <-chan *StreamedEntry[K, V] {
	return pageChannel(ctx, bc, false, makeStreamedEntry[K, V])
}

func executeValuesNoFilter[K comparable, V any](ctx context.Context, bc *baseClient[K, V]) <-chan *StreamedValue[V] {
	return pageChannel(ctx, bc, false, func(_ *K, v *V, err error) *StreamedValue[V] {
		if v == nil {
			return &StreamedValue[V]{Err: err, IsValueEmpty: err == nil}
		}
		return &StreamedValue[V]{Value: *v}
	})
}

func (bc *baseClient[K, V]) walkPages(ctx context.Context, keysOnly bool, yield func(*K, *V) bool) error {
	if bc.extend != nil {
		if err := bc.ensureEntryConnection(ctx); err != nil {
			return err
		}
		filter, err := bc.session.serializeControl(filters.Always())
		if err != nil {
			return err
		}
		err = bc.extend.Query(ctx, filter, keysOnly, func(k, v []byte) error {
			key, e := bc.keySerializer.Deserialize(k)
			if e != nil {
				return e
			}
			if key == nil {
				return errors.New("missing query key")
			}
			var value *V
			if !keysOnly {
				value, e = bc.valueSerializer.Deserialize(v)
				if e != nil {
					return e
				}
			}
			if !yield(key, value) {
				return ErrDone
			}
			return nil
		})
		if err == ErrDone {
			return nil
		}
		return extendError(err)
	}
	var cookie []byte
	for {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		next, err := bc.walkPage(ctx, keysOnly, cookie, yield)
		if err != nil || len(next) == 0 {
			return err
		}
		cookie = next
	}
}

func (bc *baseClient[K, V]) walkPage(parent context.Context, keysOnly bool, cookie []byte, yield func(*K, *V) bool) ([]byte, error) {
	// Stop the transport even if the consumer pauses on a decode error.
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	// Hand rows directly to the consumer. A paused caller can hold up
	// this producer, but cannot drain the bounded v1 inbox into a second
	// queue. The v0 stream has its own transport flow control.
	rows := make(chan BinaryKeyAndValue)
	var terminal error
	go func() {
		defer close(rows)
		terminal = bc.readPage(ctx, keysOnly, cookie, func(row BinaryKeyAndValue) {
			select {
			case rows <- row:
			case <-ctx.Done():
			}
		})
	}()
	var next []byte
	var header bool
	for {
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case r, open := <-rows:
			if err := context.Cause(ctx); err != nil {
				return nil, err
			}
			if !open {
				// Closing rows publishes terminal. Only a clean page
				// permits use of the continuation, even with no data rows.
				if terminal != nil {
					return nil, terminal
				}
				if !header {
					return nil, errors.New("missing page cookie")
				}
				return next, nil
			}
			if !header {
				next, header = r.Cookie, true
				continue
			}
			key, err := bc.keySerializer.Deserialize(r.Key)
			if err != nil {
				return nil, err
			}
			if key == nil {
				return nil, errors.New("missing key in page response")
			}
			var value *V
			if !keysOnly {
				value, err = bc.valueSerializer.Deserialize(r.Value)
				if err != nil {
					return nil, err
				}
			}
			if err := context.Cause(ctx); err != nil {
				return nil, err
			}
			if !yield(key, value) {
				return nil, nil
			}
		}
	}
}

func (bc *baseClient[K, V]) readPage(ctx context.Context, keysOnly bool, cookie []byte, emit func(BinaryKeyAndValue)) error {
	if err := bc.ensureClientConnectionContext(ctx); err != nil {
		return err
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if bc.getProtocolVersion() > 0 {
		return bc.session.v1StreamManagerCache.readPage(ctx, bc.name, keysOnly, cookie, emit)
	}
	req := &pb.PageRequest{Cache: bc.name, Scope: bc.sessionOpts.Scope, Format: bc.format, Cookie: cookie}
	if keysOnly {
		stream, err := bc.client.NextKeySetPage(ctx, req)
		if err != nil {
			return err
		}
		for first := true; ; first = false {
			row, err := stream.Recv()
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			if first {
				emit(BinaryKeyAndValue{Cookie: row.Value})
			} else {
				emit(BinaryKeyAndValue{Key: row.Value})
			}
		}
	}
	stream, err := bc.client.NextEntrySetPage(ctx, req)
	if err != nil {
		return err
	}
	for first := true; ; first = false {
		row, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if first && (len(row.Key) != 0 || len(row.Value) != 0) {
			return errors.New("expected page cookie before entries")
		}
		if !first && len(row.Value) == 0 {
			return errors.New("missing value in entry page")
		}
		emit(BinaryKeyAndValue{Cookie: row.Cookie, Key: row.Key, Value: row.Value})
	}
}
