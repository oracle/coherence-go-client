/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package coherence

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/oracle/coherence-go-client/v2/coherence/filters"
	"github.com/oracle/coherence-go-client/v2/internal/controls"
	pb "github.com/oracle/coherence-go-client/v2/proto/v1"
	"google.golang.org/protobuf/proto"
)

// OrderTarget selects what the server compares. Every page contains entries.
type OrderTarget uint8

const (
	OrderByKey OrderTarget = iota + 1
	OrderByValue
	OrderByEntry
)

// OrderedPageOptions controls a forward traversal. Target and PageSize are
// required. ByteLimit includes page metadata. Timeout bounds each server
// selection independently of the caller's deadline.
type OrderedPageOptions struct {
	Target     OrderTarget
	Descending bool          // reverse the primary order only
	PageSize   int           // 1 to 1000
	ByteLimit  int           // 256 to 1 MiB, zero selects 1 MiB
	Timeout    time.Duration // whole milliseconds from 1 ms to 30 s, zero selects 10 s
}

// ErrOrderedQueryInvalidated means the original cache or connection is no
// longer available for continuation. Start a new query if appropriate.
var ErrOrderedQueryInvalidated = errors.New("ordered query invalidated")

// OrderedPages reads a weakly consistent server ordering on one gRPC stream.
// Changing a rank during traversal can skip or repeat a key. There is no
// snapshot or reconnect continuation. Always Close when stopping early.
// Use one reader at a time. Close can interrupt an active fetch.
type OrderedPages[K comparable, V any] struct {
	bc           *baseClient[K, V]
	def          *pb.QueryPageDefinition
	selected     *bulkRows[K]
	mu           sync.Mutex
	busy, closed bool
	stream       controlStream
	// Only the active reader touches traversal state.
	ordinal uint64
	expires int64
	token   []byte
	last    *pb.QueryPageRequest
	raw     []byte
}

// NewOrderedPages freezes the filter and optional [OrderBy] comparator.
// A nil filter matches every entry. Keys and values default to Java natural
// order, null first ascending. Entry ordering requires a comparator. Ties use
// ascending storage binary key order even for descending queries. The first
// Next opens a dedicated CacheService 3 stream. The proxy checks owner support.
func NewOrderedPages[K comparable, V any](source NamedMap[K, V], predicate filters.Filter, opts OrderedPageOptions, order ...QueryOrder) (*OrderedPages[K, V], error) {
	if controls.Missing(source) {
		return nil, errors.New("ordered pages require a cache or map")
	}
	bc := source.getBaseClient()
	if err := bc.handleError(); err != nil {
		return nil, err
	}
	if bc.extend != nil || bc.getProtocolVersion() < 1 {
		return nil, fmt.Errorf("%w: ordered pages require gRPC v1", ErrUnsupportedOperation)
	}
	if opts.ByteLimit == 0 {
		opts.ByteLimit = 1 << 20
	}
	if opts.Timeout == 0 {
		opts.Timeout = 10 * time.Second
	}
	if opts.Target < OrderByKey || opts.Target > OrderByEntry ||
		opts.PageSize < 1 || opts.PageSize > 1000 ||
		opts.ByteLimit < 256 || opts.ByteLimit > 1<<20 ||
		opts.Timeout < time.Millisecond || opts.Timeout > 30*time.Second || opts.Timeout%time.Millisecond != 0 {
		return nil, errors.New("invalid ordered page target, row limit, byte limit or timeout")
	}
	if len(order) > 1 || len(order) == 1 && order[0].comparator == nil || opts.Target == OrderByEntry && len(order) == 0 {
		return nil, errors.New("expected at most one comparator, required for entry order")
	}
	filter, selected, _, err := bc.freezeQueryFilter(predicate)
	if err != nil {
		return nil, err
	}
	def := &pb.QueryPageDefinition{
		QueryId:       make([]byte, 16),
		Filter:        filter,
		Target:        pb.QueryPageDefinition_OrderingTarget(opts.Target),
		Descending:    opts.Descending,
		RowLimit:      uint32(opts.PageSize),
		ByteLimit:     uint32(opts.ByteLimit),
		TimeoutMillis: uint32(opts.Timeout.Milliseconds()),
	}
	rand.Read(def.QueryId)
	if len(order) == 1 {
		def.Comparator, err = bc.session.encodeControlAs(order[0].comparator, "comparator")
		if err != nil {
			return nil, err
		}
	}
	if proto.Size(def) > 64<<10 {
		return nil, fmt.Errorf("%w: ordered query definition exceeds 64 KiB", ErrQueryLimit)
	}
	return &OrderedPages[K, V]{bc: bc, def: def, selected: selected}, nil
}

// Next returns up to PageSize entries. A nil value is a stored null.
// A short page may have a successor. An empty slice with no error indicates
// exhaustion. A failed fetch terminates the query without returning any rows.
func (q *OrderedPages[K, V]) Next(ctx context.Context) ([]Entry[K, *V], error) {
	return q.run(ctx, fetchPage)
}

// Replay explicitly requests the most recent nonfinal page again on the
// same stream. It neither advances the query nor extends its fixed expiry.
// A subsequent Next replaces the replay window. There are no automatic retries.
func (q *OrderedPages[K, V]) Replay(ctx context.Context) ([]Entry[K, *V], error) {
	return q.run(ctx, replayPage)
}

// Close releases an idle server query. During a fetch it cancels the
// dedicated stream instead. Closing a closed query is harmless.
func (q *OrderedPages[K, V]) Close(ctx context.Context) error {
	_, err := q.run(ctx, releasePages)
	return err
}

type pageAction uint8

const (
	fetchPage pageAction = iota
	replayPage
	releasePages
)

func (q *OrderedPages[K, V]) run(parent context.Context, action pageAction) (rows []Entry[K, *V], err error) {
	q.mu.Lock()
	if q.busy {
		defer q.mu.Unlock()
		if action == releasePages {
			q.stream.cancel(context.Canceled)
			return nil, nil
		}
		return nil, errors.New("ordered page request already active")
	}
	if action == replayPage && (q.closed || q.last == nil) {
		q.mu.Unlock()
		return nil, errors.New("no ordered page available for replay")
	}
	if q.closed || action == releasePages && q.stream.rpc == nil {
		q.closed = true
		q.mu.Unlock()
		return nil, nil
	}
	q.busy = true
	s := &q.stream
	if s.ctx == nil {
		s.ctx, s.cancel = q.bc.pages.bind()
	}
	q.mu.Unlock()

	ctx, cancel := queryContext(parent, q.bc.session)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { s.cancel(context.Cause(ctx)) })
	done := true
	defer func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		stop()
		if e := q.bc.handleError(); e != nil {
			err = e
		} else if e := context.Cause(ctx); e != nil {
			err = e
		} else if e := context.Cause(s.ctx); e != nil {
			err = e
		}
		if err != nil {
			rows = nil
		}
		q.busy = false
		if done || err != nil {
			q.closed = true
			s.cancel(nil)
			s.rpc = nil
			q.raw, q.last, q.token = nil, nil, nil
		}
	}()
	if err = q.bc.handleError(); err != nil {
		return nil, err
	}
	if err = context.Cause(ctx); err != nil {
		return nil, err
	}
	if s.rpc == nil {
		// Close and lifecycle loss also interrupt the readiness wait.
		wait, cancelWait := context.WithCancelCause(ctx)
		stopWait := context.AfterFunc(s.ctx, func() { cancelWait(context.Cause(s.ctx)) })
		err = q.bc.ensureEntryConnection(wait)
		stopWait()
		cancelWait(nil)
		if err != nil {
			return nil, err
		}
		version := int32(3)
		if q.bc.session.sessOpts.guardedCache {
			version = 4
		}
		if err = s.open(q.bc.session, q.bc.name, version); err != nil {
			return nil, err
		}
	}
	if action != releasePages {
		rows, done, err = q.fetch(ctx, action == replayPage)
		if err != nil || !done {
			return rows, err
		}
	}
	_, err = s.request(&pb.QueryPageRequest{Operation: &pb.QueryPageRequest_ReleaseQueryId{ReleaseQueryId: q.def.QueryId}})
	return rows, err
}

func (q *OrderedPages[K, V]) fetch(ctx context.Context, replay bool) ([]Entry[K, *V], bool, error) {
	req := q.last
	ordinal := q.ordinal
	switch {
	case replay:
		ordinal--
	case ordinal == 0:
		req = &pb.QueryPageRequest{Operation: &pb.QueryPageRequest_Open{Open: q.def}}
	default:
		req = &pb.QueryPageRequest{Operation: &pb.QueryPageRequest_Continuation{Continuation: q.token}}
	}
	answer, err := q.stream.request(req)
	if err != nil {
		return nil, true, err
	}
	if answer == nil || len(answer.Value) > int(q.def.ByteLimit) {
		return nil, true, errors.New("missing or oversized ordered page")
	}
	if replay && !bytes.Equal(answer.Value, q.raw) {
		return nil, true, errors.New("ordered page replay changed")
	}
	var page pb.QueryPageResponse
	if err = answer.UnmarshalTo(&page); err != nil {
		return nil, true, err
	}
	if !bytes.Equal(page.QueryId, q.def.QueryId) || page.Ordinal != ordinal ||
		page.RowLimit != q.def.RowLimit || page.ByteLimit != q.def.ByteLimit ||
		page.ExpiresAtMillis <= 0 || q.expires != 0 && q.expires != page.ExpiresAtMillis ||
		len(page.Entries) > int(q.def.RowLimit) || proto.Size(&page) > int(q.def.ByteLimit) {
		return nil, true, errors.New("invalid ordered page identity, expiry or applied limits")
	}
	if page.End && len(page.Continuation) != 0 ||
		!page.End && (len(page.Continuation) != 16 || bytes.Equal(page.Continuation, req.GetContinuation()) || len(page.Entries) == 0) {
		return nil, true, errors.New("invalid ordered page continuation")
	}
	// Check membership and uniqueness across this entire page before
	// running application readers. A later page can repeat a key.
	keys := newBulkRows(q.bc.keySerializer, nil)
	for _, row := range page.Entries {
		if row == nil || len(row.Key) == 0 || len(row.Value) == 0 {
			return nil, true, errors.New("missing ordered page key or value")
		}
		if err = keys.checkFrame(row.Key); err != nil {
			return nil, true, err
		}
	}
	if q.selected != nil {
		for id := range keys.ids {
			if _, ok := q.selected.ids[id]; !ok {
				return nil, true, errors.New("unexpected ordered query key")
			}
		}
	}
	rows := make([]Entry[K, *V], len(page.Entries))
	for i, row := range page.Entries {
		if err = context.Cause(ctx); err != nil {
			return nil, true, err
		}
		if err = context.Cause(q.stream.ctx); err != nil {
			return nil, true, err
		}
		key, e := q.bc.keySerializer.Deserialize(row.Key)
		if e != nil {
			return nil, true, e
		}
		if key == nil {
			return nil, true, errors.New("null ordered page key")
		}
		rows[i].Key = *key
		rows[i].Value, err = q.bc.valueSerializer.Deserialize(row.Value)
		if err != nil {
			return nil, true, err
		}
	}
	if !replay && !page.End {
		q.ordinal++
		q.expires, q.token = page.ExpiresAtMillis, page.Continuation
		q.last, q.raw = req, answer.Value
	}
	return rows, page.End, nil
}
