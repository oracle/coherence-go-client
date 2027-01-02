/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
)

// A simple subscriber has no local poll cursor. Keep the allocation check,
// connector operation and verification in one connection gate. The reader
// observes allocation changes in wire order, including loss and reacquisition
// of the same channel before a reply.
type topicAllocation struct {
	epoch uint64
	owned []int32
	count int32
}

func (a topicAllocation) owns(ch int32) bool {
	if ch < 0 || (a.count > 0 && ch >= a.count) {
		return false
	}
	if a.count > 0 && len(a.owned) == 0 {
		return true
	}
	_, ok := slices.BinarySearch(a.owned, ch)
	return ok
}

func (t *TopicChannel) allocationFor(ctx context.Context, channels []int32) (topicAllocation, error) {
	var a topicAllocation
	var err error
	if t.group == "" {
		// GetOwnedChannels reports group allocations only. An anonymous
		// subscriber has its own copy of the selected channels.
		err = t.exchange(ctx, true, 1, nil, false, func(d *decoder) {
			a.count = d.boxedInt()
			if a.count <= 0 {
				d.err = errWire
			}
			a.owned = t.selected
			a.epoch = t.allocation.Load()
		})
	} else {
		err = t.exchange(ctx, false, 13, nil, false, func(d *decoder) {
			a.owned = d.channels(false)
			t.restrict(a.owned)
			a.epoch = t.allocation.Load()
		})
	}
	if err != nil {
		return a, err
	}
	for _, ch := range channels {
		if !a.owns(ch) {
			return a, ErrNotOwner
		}
	}
	return a, nil
}

func (d *decoder) positionMap() map[int32]Position {
	d.expect(pofMap)
	positions := make(map[int32]Position)
	for range d.topicSize(maxTopicBatch) {
		ch := d.boxedInt()
		p := d.position()
		if _, dup := positions[ch]; ch < 0 || dup || d.err != nil {
			d.err = errWire
			return nil
		}
		positions[ch] = p
	}
	return positions
}

func (t *TopicChannel) positions(ctx context.Context, a topicAllocation, op int64, m message) (map[int32]Position, error) {
	var result map[int32]Position
	err := t.exchangeBound(ctx, false, op, m, false, &a.epoch, func(d *decoder) { result = d.positionMap() })
	if err != nil {
		return nil, err
	}
	if a.epoch != t.allocation.Load() {
		return nil, ErrNotOwner
	}
	return result, nil
}

func (p Position) boundary() bool { return p.Page >= 0 && p.Offset >= -1 }
func (p Position) unset() bool    { return p.Page == -1 && (p.Offset == -1 || p.Offset == math.MaxInt32) }

// Heads returns the boundaries before the first retained pages. Java
// dereferences the first page of every requested channel. Restrict the
// request to populated channels using the subscriber's own GetTails.
func (t *TopicChannel) Heads(ctx context.Context, channels []int32) (map[int32]Position, error) {
	if len(channels) > maxTopicBatch {
		return nil, errors.New("too many topic channels")
	}
	if err := t.s.acquire(ctx); err != nil {
		return nil, err
	}
	defer t.s.unlock()
	a, err := t.allocationFor(ctx, channels)
	if err != nil {
		return nil, err
	}
	tails, err := t.positions(ctx, a, 22, nil)
	if err != nil {
		return nil, err
	}
	active := make([]int32, 0, len(tails))
	for ch, p := range tails {
		if !p.boundary() && !p.unset() {
			return nil, errWire
		}
		if len(channels) == 0 && a.owns(ch) && p.valid() {
			active = append(active, ch)
		}
	}
	if len(channels) == 0 {
		slices.Sort(active)
	}
	for _, ch := range channels {
		if tail, ok := tails[ch]; ok && tail.valid() {
			active = append(active, ch)
		}
	}
	if len(active) == 0 {
		return map[int32]Position{}, nil
	}
	var m message
	if err = m.field(10, active); err != nil {
		return nil, err
	}
	heads, err := t.positions(ctx, a, 21, m)
	if err != nil {
		return nil, err
	}
	if len(heads) != len(active) {
		return nil, errWire
	}
	for _, ch := range active {
		p, ok := heads[ch]
		if !ok || p.Page < 0 || p.Offset != -1 {
			return nil, errWire
		}
	}
	return heads, nil
}

// Seek returns the next head and the actual bounded position, respectively.
// A seek can roll back the durable group. It never delivers or commits a row.
func (t *TopicChannel) Seek(ctx context.Context, ch int32, p Position) (Position, Position, error) {
	var head, actual Position
	if ch < 0 || !p.boundary() {
		return head, actual, errors.New("invalid seek position")
	}
	if err := t.s.acquire(ctx); err != nil {
		return head, actual, err
	}
	defer t.s.unlock()
	a, err := t.allocationFor(ctx, []int32{ch})
	if err != nil {
		return head, actual, err
	}
	var m message
	m.ints(11, pofMap, 1, pofInt32, int64(ch), pagedPosition, 0, 0, pofInt64, p.Page, 1, pofInt32, int64(p.Offset), -1)
	err = t.exchangeBound(ctx, false, 23, m, true, &a.epoch, func(d *decoder) {
		// SeekProcessor.Result v1, not the CommitResult envelope.
		d.expect(pofMap, 1, pofInt32, int64(ch), 589, 1, 0)
		head = d.position()
		d.expect(1)
		actual = d.position()
		d.expect(-1)
		beforeZero := actual == (Position{-1, math.MaxInt32}) && head == (Position{})
		if !head.valid() || !(actual.boundary() || beforeZero) || !actual.before(head) {
			d.err = errWire
			return
		}
		if a.epoch != t.allocation.Load() {
			d.err = ErrNotOwner
			return
		}
		for key := range t.delivered {
			if key.channel == ch {
				delete(t.delivered, key)
			}
		}
		delete(t.lastCommit, ch)
	})
	if err != nil {
		return Position{}, Position{}, err
	}
	if t.group != "" {
		// Check the server's actual watermark. A successful response alone
		// does not prove that an older owner rolled back a later commit.
		var progress map[int32]Position
		progress, err = t.positions(ctx, a, 20, nil)
		if last, ok := progress[ch]; ok && !last.unset() && (!last.boundary() || actual.before(last)) {
			err = errors.New("group commit ahead of seek position")
		}
	}
	if err == nil && a.epoch != t.allocation.Load() {
		err = ErrNotOwner
	}
	if err != nil {
		t.Close()
		return Position{}, Position{}, fmt.Errorf("%w: seek acknowledged but progress unverified: %w", ErrUncertain, err)
	}
	return head, actual, nil
}
