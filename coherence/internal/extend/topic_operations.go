/*
 * Copyright (c) 2027 Oracle and/or its affiliates.
 * Licensed under the Universal Permissive License v 1.0 as shown at
 * https://oss.oracle.com/licenses/upl.
 */

package extend

import (
	"context"
	"errors"
	"slices"
)

func (t *TopicChannel) Count(ctx context.Context) (int32, error) {
	var n int32
	err := t.call(ctx, true, 1, nil, false, func(d *decoder) {
		n = d.topicInt()
		if n <= 0 {
			d.err = errWire
		}
	})
	return n, err
}

func (t *TopicChannel) Group(ctx context.Context, group string, create bool) error {
	if group == "" {
		return errors.New("missing subscriber group")
	}
	op := int64(3)
	if create {
		op = 2
	}
	var m message
	if err := m.field(10, group); err != nil {
		return err
	}
	return t.call(ctx, false, op, m, true, func(d *decoder) { d.expect(pofNull) })
}

func (t *TopicChannel) Groups(ctx context.Context) ([]string, error) {
	var result []string
	err := t.call(ctx, true, 6, nil, false, func(d *decoder) {
		d.expect(pofCollection)
		seen := map[string]bool{}
		for range d.topicSize(maxTopicBatch) {
			name, anon := d.subscriberGroup()
			if d.err != nil || anon || seen[name] {
				d.err = errWire
				return
			}
			seen[name] = true
			result = append(result, name)
		}
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (t *TopicChannel) Remaining(ctx context.Context, group string, channels []int32) (int32, error) {
	var m message
	if err := m.field(10, group); err != nil {
		return 0, err
	}
	if len(channels) > 0 {
		if err := m.field(11, channels); err != nil {
			return 0, err
		}
	}
	var n int32
	err := t.call(ctx, false, 1, m, false, func(d *decoder) {
		n = d.topicInt()
		if n < 0 {
			d.err = errWire
		}
	})
	return n, err
}

func (t *TopicChannel) Destroy(ctx context.Context) error {
	return t.call(ctx, true, 3, nil, true, func(d *decoder) { d.expect(pofBoolean, 1) })
}

func (t *TopicChannel) Publish(ctx context.Context, ch int32, values [][]byte) (Published, error) {
	if ch < 0 || ch >= t.ChannelCount || len(values) == 0 || len(values) > maxTopicBatch {
		return Published{}, errors.New("invalid topic offer")
	}
	var m message
	m.ints(10, pofInt32, int64(ch), 11, pofUniformCollection, pofBinary, int64(len(values)))
	remaining := t.batchBytes
	for _, b := range values {
		remaining -= int64(len(b))
		if len(b) == 0 || remaining < 0 || len(m)+len(b) > maxFrame {
			return Published{}, errors.New("invalid or oversized topic batch")
		}
		m.ints(int64(len(b)))
		m = append(m, b...)
	}
	var result Published
	err := t.call(ctx, false, 7, m, true, func(d *decoder) { result = d.published(ch, len(values)) })
	if err != nil {
		return Published{}, err
	}
	return result, nil
}

func (t *TopicChannel) Heartbeat(ctx context.Context) error {
	return t.call(ctx, false, 24, nil, false, func(d *decoder) { d.expect(pofNull) })
}

// Allocation changes and replies are processed in wire order by the same
// reader. Regaining a channel never restores the old delivery records.
func (t *TopicChannel) restrict(channels []int32) {
	if t.group == "" {
		return
	}
	keep := make(map[int32]bool, len(channels))
	for _, ch := range channels {
		keep[ch] = true
	}
	for k := range t.delivered {
		if !keep[k.channel] {
			delete(t.delivered, k)
		}
	}
	for ch := range t.lastCommit {
		if !keep[ch] {
			delete(t.lastCommit, ch)
		}
	}
}

func (t *TopicChannel) Owned(ctx context.Context) ([]int32, error) {
	var result []int32
	err := t.call(ctx, false, 13, nil, false, func(d *decoder) {
		result = d.channels(false)
		t.restrict(result)
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (t *TopicChannel) Receive(ctx context.Context, limit int32) ([]Element, error) {
	if limit == 0 {
		limit = 1
	}
	if limit < 1 || limit > maxTopicBatch {
		return nil, errors.New("invalid topic receive limit")
	}
	var m message
	m.ints(11, pofInt32, int64(limit))
	var elements []Element
	err := t.call(ctx, false, 26, m, false, func(d *decoder) {
		elements = d.received(int(limit))
		if len(elements)+len(t.delivered) > maxTopicBatch {
			d.err = errors.New("too many uncommitted topic positions")
			return
		}
		for _, e := range elements {
			t.delivered[delivery{e.Channel, e.Position}] = struct{}{}
		}
	})
	if err != nil {
		return nil, err
	}
	return elements, nil
}

func (t *TopicChannel) IsCommitted(ctx context.Context, ch int32, p Position) (bool, error) {
	var m message
	m.position(ch, p)
	var ok bool
	err := t.call(ctx, false, 19, m, false, func(d *decoder) {
		d.expect(pofBoolean)
		switch d.number(32) {
		case 1:
			ok = true
		case 0:
		default:
			d.err = errWire
		}
	})
	return ok, err
}

func (t *TopicChannel) LastCommitted(ctx context.Context) (map[int32]Position, error) {
	positions := make(map[int32]Position)
	err := t.call(ctx, false, 20, nil, false, func(d *decoder) {
		d.expect(pofMap)
		for range d.topicSize(maxTopicBatch) {
			ch := d.topicInt()
			p := d.position()
			if _, duplicate := positions[ch]; ch < 0 || duplicate || d.err != nil {
				d.err = errWire
				return
			}
			positions[ch] = p
		}
	})
	if err != nil {
		return nil, err
	}
	return positions, nil
}

// Inspect the current allocation and the exact delivered pair before
// dispatch. This cannot make the two requests atomic. The actual commit
// result remains authoritative and a raced revocation is reported.
func (t *TopicChannel) Commit(ctx context.Context, ch int32, p Position) (CommitResult, error) {
	if ch < 0 || !p.valid() {
		return CommitResult{}, errors.New("invalid topic position")
	}
	if err := t.s.acquire(ctx); err != nil {
		return CommitResult{}, err
	}
	defer t.s.unlock()
	var owned, delivered, committed bool
	err := t.exchange(ctx, false, 13, nil, false, func(d *decoder) {
		channels := d.channels(false)
		t.restrict(channels)
		// Java's connector reports group assignments only. Anonymous
		// subscribers own their independent deliveries.
		owned = t.group == "" || slices.Contains(channels, ch)
		_, delivered = t.delivered[delivery{ch, p}]
		last, ok := t.lastCommit[ch]
		committed = ok && !last.before(p)
	})
	if err != nil {
		return CommitResult{}, err
	}
	if !owned {
		return CommitResult{}, ErrNotOwner
	}
	if committed {
		return CommitResult{Status: "AlreadyCommitted"}, nil
	}
	if !delivered {
		return CommitResult{}, ErrRejectedCommit
	}
	var m message
	m.position(ch, p)
	var result CommitResult
	err = t.exchange(ctx, false, 17, m, true, func(d *decoder) {
		result = d.committed(ch, p)
		if d.err != nil {
			return
		}
		if _, ok := t.delivered[delivery{ch, p}]; !ok && result.Status == "Committed" {
			result.Status = "Unowned"
		}
		if result.Status == "Committed" || result.Status == "AlreadyCommitted" {
			t.lastCommit[ch] = p
			for k := range t.delivered {
				if k.channel == ch && !p.before(k.position) {
					delete(t.delivered, k)
				}
			}
		}
	})
	if err != nil {
		return CommitResult{}, err
	}
	return result, nil
}
