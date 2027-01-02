/*
 * Copyright (c) 2026, 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"context"
	"errors"
	"iter"
	"math"
	"sync"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/coherence/internal/extend"
	ctl "github.com/oracle/coherence-go-client/v2/internal/pofwire"
	pb1 "github.com/oracle/coherence-go-client/v2/proto/v1"
)

// QueryPager navigates fresh server-side LimitFilter queries. Use only with
// qualified proxies. gRPC needs Coherence fixes #228 and #248. Extend uses
// pass-through POF, with natural Safe(true) and Inverse order on int16,
// int32, int64, bool and string values. Ordered Extend requests can return
// a cumulative prefix, bounded to 1,048,576 requested rows and one 16 MiB
// response. Use Page(0) to start over after losing the cache binding.
// A page number is a zero-based offset in the current result, never a snapshot
// or a continuation token. Writes, ownership changes and equal ranks can
// shift rows between requests. Use StreamEntryPages for one continuous scan.
//
// A pager holds no open RPC between calls. Use one caller at a time.
// Failure discards the entire requested page and leaves the position intact.
type QueryPager[T any] struct {
	mu            sync.Mutex
	size, current int
	done          bool
	query         func(context.Context, int) iter.Seq2[T, error]
	native        func(context.Context, int, *extend.PageState) ([]T, *extend.PageState, error)
	state         *extend.PageState
}

// NewEntryPager freezes a predicate and optional value comparator and starts
// before page zero. A nil predicate matches all entries. See [QueryPager]
// for server requirements and ordering limits.
func NewEntryPager[K comparable, V any](source NamedMap[K, V], predicate filters.Filter, size int, order ...QueryOrder) (*QueryPager[Entry[K, *V]], error) {
	return newPager(source, predicate, size, order, pb1.NamedCacheRequestType_QueryEntries, func(k *K, v *V) Entry[K, *V] {
		return Entry[K, *V]{Key: *k, Value: v}
	})
}

// NewValuePager returns matching values, including nil for a stored null.
// Equal values from distinct keys retain separate rows. See [QueryPager].
func NewValuePager[K comparable, V any](source NamedMap[K, V], predicate filters.Filter, size int, order ...QueryOrder) (*QueryPager[*V], error) {
	return newPager(source, predicate, size, order, pb1.NamedCacheRequestType_QueryValues, func(_ *K, v *V) *V { return v })
}

// NewKeyPager pages matching keys in server order. See [QueryPager].
func NewKeyPager[K comparable, V any](source NamedMap[K, V], predicate filters.Filter, size int) (*QueryPager[K], error) {
	return newPager(source, predicate, size, nil, pb1.NamedCacheRequestType_QueryKeys, func(k *K, _ *V) K { return *k })
}

// Page order is reused both inside the limit filter and as a separate
// comparator argument. Keep its serialized form without implementing Filter.
type pageComparator struct{ ctl.Frozen }

func (p *pageComparator) MarshalJSON() ([]byte, error) { return []byte(p.Frozen), nil }

// The wire form is private to pagers. It cannot be nested in other filters
// or used for listener registrations and mutations.
type pageFilter struct {
	filters.Filter `json:"-"`
	Class          string          `json:"@class"`
	Order          *pageComparator `json:"comparator,omitempty"`
	Condition      *viewPredicate  `json:"filter"`
	Number         int32           `json:"page"`
	Size           int32           `json:"pageSize"`
}

func (f *pageFilter) POFControl() ctl.Object {
	var order any
	if f.Order != nil {
		order = ctl.Nested(f.Order)
	}
	// LimitFilter writes both anchors as boxed null when paging by offset.
	return ctl.New(78, ctl.Nested(f.Condition), ctl.PrimitiveInt(f.Size), ctl.PrimitiveInt(f.Number), order, nil, nil)
}

func validatePager[K comparable, V any](m NamedMap[K, V], size int, orders []QueryOrder) error {
	if m == nil || size < 1 || size > math.MaxInt32 {
		return errors.New("pager requires a source and a positive Java int page size")
	}
	if len(orders) > 1 || (len(orders) == 1 && orders[0].comparator == nil) {
		return errors.New("expected one non-nil comparator")
	}
	bc := m.getBaseClient()
	if bc.session.GetTransport() == TransportExtend {
		if size > extend.MaxPageRows {
			return ErrQueryLimit
		}
		return bc.handleError()
	}
	return nil
}

func newPager[K comparable, V, T any](m NamedMap[K, V], f filters.Filter, size int, orders []QueryOrder, kind pb1.NamedCacheRequestType, project func(*K, *V) T) (*QueryPager[T], error) {
	if err := validatePager(m, size, orders); err != nil {
		return nil, err
	}
	if f == nil {
		f = filters.Always()
	}
	s := m.getBaseClient().session
	condition, err := s.freezePredicate(f)
	if err != nil {
		return nil, err
	}
	var order *pageComparator
	var args []QueryOrder
	if len(orders) == 1 {
		frame, err := s.encodeControlAs(orders[0].comparator, "comparator")
		if err != nil {
			return nil, err
		}
		order = &pageComparator{Frozen: ctl.Frozen(frame[1:])}
		args = []QueryOrder{{comparator: order}}
	}
	if s.GetTransport() == TransportExtend {
		return newExtendPager(m.getBaseClient(), condition, order, size, kind == pb1.NamedCacheRequestType_QueryKeys, project)
	}
	return &QueryPager[T]{size: size, current: -1, query: func(ctx context.Context, n int) iter.Seq2[T, error] {
		page := &pageFilter{Class: "util.filter.LimitFilter", Condition: condition, Number: int32(n), Size: int32(size), Order: order}
		return iterateQuery(ctx, m, kind, page, args, project)
	}}, nil
}

// Page requests a specific zero-based page, even after reaching the end.
// The server evaluates the filter again. Page zero restarts navigation.
func (p *QueryPager[T]) Page(ctx context.Context, n int) ([]T, error) {
	return p.fetch(ctx, n, 0)
}

// Next requests the following page, starting at page zero. After a short
// page it returns no rows without another RPC until Page or Previous is used.
func (p *QueryPager[T]) Next(ctx context.Context) ([]T, error) {
	return p.fetch(ctx, 0, 1)
}

// Previous requests the page before the last successful request. It returns
// an error before the first request or at page zero.
func (p *QueryPager[T]) Previous(ctx context.Context) ([]T, error) {
	return p.fetch(ctx, 0, -1)
}

func (p *QueryPager[T]) fetch(ctx context.Context, n, step int) ([]T, error) {
	if p == nil || (p.query == nil && p.native == nil) || p.size < 1 {
		return nil, errors.New("uninitialized query pager")
	}
	if !p.mu.TryLock() {
		return nil, errors.New("a page request is already active")
	}
	defer p.mu.Unlock()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if step > 0 && p.done {
		if p.state != nil {
			return nil, extendError(p.state.Check())
		}
		return nil, nil
	}
	if step != 0 {
		n = p.current + step
	}
	if n < 0 || n >= math.MaxInt32/p.size {
		return nil, errors.New("page outside Java offset range")
	}
	rows, state, err := p.readPage(ctx, n)
	if err != nil {
		return nil, err
	}
	if err = context.Cause(ctx); err != nil {
		return nil, err
	}
	p.current, p.done, p.state = n, len(rows) < p.size, state
	return rows, nil
}

func (p *QueryPager[T]) readPage(ctx context.Context, n int) ([]T, *extend.PageState, error) {
	if p.native != nil {
		return p.native(ctx, n, p.state)
	}
	var rows []T
	for row, err := range p.query(ctx, n) {
		if err != nil {
			return nil, nil, err
		}
		if len(rows) == p.size {
			return nil, nil, errors.New("server returned more than the requested page size")
		}
		rows = append(rows, row)
	}
	return rows, nil, nil
}
