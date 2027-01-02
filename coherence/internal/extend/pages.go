/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"bytes"
	"context"
	"errors"
	"io"
)

// MaxPageRows also bounds the cumulative prefix needed for ordered pages.
const MaxPageRows = maxRows

// A numbered page is a single Query with a LimitFilter. The two anchors
// are null on the supported pass-through POF profile. FilterCookie is a
// structured POF object, never a Binary transfer cookie.
type PageRequest struct {
	Predicate, Order []byte // inline, without an external serializer marker
	Size, Number     int
	KeysOnly         bool
}

// PageState belongs to one logical pager and one cache binding. A new
// state is staged while the previous successful page stays immutable.
type PageState struct {
	handle *Handle
	cache  *Cache
	epoch  uint64
	cookie []byte
}

var errPageLost = errors.New("Extend pager lost its original cache binding; restart with Page(0)")

func (p *PageState) Check() error {
	if p.handle.released.Load() {
		return ErrReleased
	}
	s := p.cache.session
	if s.IsClosed() || p.handle.client.current.Load() != s || p.epoch != p.cache.pageEpoch.Load() {
		return errPageLost
	}
	return nil
}

func (q *PageRequest) operation() operation {
	op := operation{code: query, keysOnly: q.KeysOnly, limit: q, seen: make(map[string]struct{})}
	op.fields.ints(1, 78, 0, 0)
	op.fields = append(op.fields, q.Predicate...)
	op.fields.ints(1, pofInt32, int64(q.Size))
	if q.Number > 0 {
		op.fields.ints(2, pofInt32, int64(q.Number))
	}
	op.fields.ints(3)
	if q.Order == nil {
		op.fields.ints(pofNull)
	} else {
		op.fields = append(op.fields, q.Order...)
	}
	op.fields.ints(4, pofNull, 5, pofNull, -1)
	return op
}

// Recheck the channel after waiting for the dispatch gate.
func (op *operation) resumePage(prev *PageState, cache *Cache) error {
	if prev == nil {
		return nil
	}
	if prev.cache != cache {
		return errPageLost
	}
	op.filterCookie = prev.cookie
	return prev.Check()
}

func (h *Handle) Page(ctx context.Context, q PageRequest, prev *PageState) ([]Pair, *PageState, error) {
	if q.Number == 0 {
		prev = nil
	}
	var prior *Session
	if prev != nil {
		if prev.handle != h {
			return nil, nil, errPageLost
		}
		if err := prev.Check(); err != nil {
			return nil, nil, err
		}
		prior = prev.cache.session
	}
	op := q.operation()
	var out reply
	var next PageState
	err := h.client.runOn(ctx, prior, func(ctx context.Context, s *Session) error {
		var err error
		out, err = h.queryPage(ctx, s, op, prev, &next)
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	return out.rows, &next, nil
}

// The dispatch gate covers the original binding check, exchange and capture
// of the new filter state. No other foreground operation can interleave.
func (h *Handle) queryPage(ctx context.Context, s *Session, op operation, prev, next *PageState) (reply, error) {
	if err := h.bind(ctx, s); err != nil {
		return reply{}, err
	}
	if h.released.Load() {
		return reply{}, ErrReleased
	}
	cache := s.caches[h.name]
	if err := op.resumePage(prev, cache); err != nil {
		return reply{}, err
	}
	out, err := h.exchangeOperation(ctx, s, op, nil)
	if err != nil {
		return reply{}, err
	}
	if cache.destroyed {
		return reply{}, ErrReleased
	}
	if prev != nil && prev.epoch != cache.pageEpoch.Load() {
		return reply{}, errPageLost
	}
	*next = PageState{handle: h, cache: cache, epoch: cache.pageEpoch.Load(), cookie: out.filterCookie}
	return out, next.Check()
}

// Match the returned LimitFilter without invoking the application's
// deserializers. Do not adopt server-supplied control objects or invent
// anchors from values. In particular, an anchored result may already have
// been sliced by a converting proxy.
func (q *PageRequest) readState(d *decoder, frame []byte, rows int) []byte {
	d.expect(7, 78, 0, 0)
	d.match(frame, q.Predicate)
	d.expect(1)
	if int(d.boxedInt()) != q.Size {
		d.err = errWire
	}
	n := int32(0)
	field := d.number(32)
	if field == 2 {
		n = d.boxedInt()
		field = d.number(32)
	}
	if int(n) != q.Number || field != 3 {
		d.err = errWire
	}
	if q.Order == nil {
		d.expect(pofNull)
	} else {
		d.match(frame, q.Order)
	}
	d.expect(4, pofNull, 5, pofNull, -1, 8)
	if q.Order != nil {
		d.expect(pofNull)
		return nil
	}
	if rows > q.Size {
		d.err = errWire
		return nil
	}
	return d.limitCookie(frame)
}

func (d *decoder) match(frame, expected []byte) {
	if d.err != nil {
		return
	}
	if !bytes.HasPrefix(frame[len(frame)-d.Len():], expected) {
		d.err = errWire
		return
	}
	_, d.err = d.Seek(int64(len(expected)), io.SeekCurrent)
}

// BinaryMap.limitQuerySequential encodes Object[]{Object[]{Integer member
// IDs}, Integer localSkip, Integer globalSkip}, or {null,-1,-1} at end.
// Check the shape and bounds before forwarding the exact original bytes.
func (d *decoder) limitCookie(frame []byte) []byte {
	start := len(frame) - d.Len()
	tag := d.number(32)
	if tag == pofNull {
		return nil
	}
	if tag != pofArray {
		d.err = errWire
		return nil
	}
	d.expect(3)
	switch d.number(32) {
	case pofNull:
		local, total := d.boxedInt(), d.boxedInt()
		if local != -1 || total != -1 {
			d.err = errWire
		}
	case pofArray:
		d.readMemberIDs()
		local, total := d.boxedInt(), d.boxedInt()
		if local < 0 || total < local {
			d.err = errWire
		}
	default:
		d.err = errWire
	}
	b := frame[start : len(frame)-d.Len()]
	if d.err != nil || len(b) > maxCookie {
		d.err = errWire
		return nil
	}
	return bytes.Clone(b)
}

func (d *decoder) readMemberIDs() {
	n := d.number(32)
	if n < 1 || n > maxCookie || n > int64(d.Len()) {
		d.err = errWire
		return
	}
	ids := make(map[int32]bool)
	for range n {
		id := d.boxedInt()
		if id <= 0 || ids[id] {
			d.err = errWire
			return
		}
		ids[id] = true
	}
}
